import json
import logging
from datetime import timedelta
from pathlib import Path
import psycopg2
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from psycopg2.extras import Json

PROJECT = Path(__file__).resolve().parents[1]


def validate_batch(data):
    "Проверяет батч и возвращает число уникальных наблюдений"
    countries_set = set()
    for country in data["countries"]:
        if not country["id"] or not country["name"] or not country["region"]["id"]:
            raise ValueError("В справочнике пропущен код, название страны или регион")
        if country["id"] in countries_set:
            raise ValueError(f"Повтор кода {country['id']} в справочнике стран")
        countries_set.add(country["id"])
    if not data["observations"]:
        raise ValueError("Батч не содержит данных")
    
    keys_seen = set()
    for observation in data["observations"]:
        country_code = observation["REF_AREA"]
        indicator = observation["INDICATOR"]
        key = (country_code, int(observation["TIME_PERIOD"]), indicator)
        if key in keys_seen:
            raise ValueError(f"Ключ {key} встречается в данных несколько раз")
        keys_seen.add(key)
        if country_code not in countries_set:
            raise ValueError(f"Код {country_code} отсутствует в справочнике")
        value = observation["OBS_VALUE"]
        if indicator == "WB_WDI_SL_UEM_TOTL_ZS" and value is not None:
            if not 0 <= float(value) <= 100:
                raise ValueError(f"Уровень безработицы находится вне диапазона 0% - 100%: {key}, значение {value}")

    return len(keys_seen)


@dag(
    dag_id="world_bank_dag",
    schedule=None,
    max_active_runs=1,
    params={"batch_id": Param(1, type="integer", minimum=1)},
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
    }
)
def world_bank_dag():
    @task
    def load_stg():
        "Загружает данные в слой STG и возвращает batch_id"
        batch_id = get_current_context()["params"]["batch_id"]
        samples_path = PROJECT / "sample_data" / f"{batch_id}.json"
        data = json.loads(samples_path.read_text())

        with psycopg2.connect("") as conn:
            with conn.cursor() as cur:
                cur.execute("INSERT INTO stg.batches (batch_id, data) VALUES (%s, %s) ON CONFLICT (batch_id) DO NOTHING", (batch_id, Json(data)))
                cur.execute("SELECT data FROM stg.batches WHERE batch_id = %s", (batch_id,))
                saved_data = cur.fetchone()[0]
                if saved_data != data:
                    raise ValueError(f"Батч {batch_id} изменился. Укажи новый batch_id")

        logging.info("STG: батч %s, наблюдений %s", batch_id, len(data["observations"]))
        return batch_id

    @task(retries=0)
    def check_batch(batch_id):
        "Проверяет батч и возвращает batch_id"
        with psycopg2.connect("") as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT data FROM stg.batches WHERE batch_id = %s", (batch_id,))
                data = cur.fetchone()[0]

        unique_keys = validate_batch(data)
        logging.info("Батч %s прошёл проверки: %s уникальных ключей", batch_id, unique_keys)
        return batch_id

    @task
    def load_ods(batch_id):
        "Загружает данные в слой ODS"
        with psycopg2.connect("") as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT processed_dttm FROM stg.batches WHERE batch_id = %s", (batch_id,))
                if cur.fetchone()[0] is not None:
                    logging.info("ODS: батч %s уже обработан", batch_id)
                    return

                sql_query = (PROJECT / "sql" / "load_ods.sql").read_text()
                cur.execute(sql_query, {"batch_id": batch_id})
                affected_rows = cur.rowcount
                cur.execute("UPDATE stg.batches SET processed_dttm = NOW() WHERE batch_id = %s", (batch_id,))
        logging.info("ODS: батч %s обработан, записано строк: %s", batch_id, affected_rows)

    batch_id = load_stg()
    checked_batch_id = check_batch(batch_id)
    load_ods(checked_batch_id)


world_bank_dag()
