from datetime import datetime
import xml.etree.ElementTree as ET
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

def ingest_food_data(**context):
    hook = PostgresHook(postgres_conn_id="postgres_data")
    conn = hook.get_conn()
    cur = conn.cursor()

    tree = ET.parse("/opt/airflow/data/nutrition.xml")
    root = tree.getroot()

    for food_elem in root.findall("food"):
        name = (food_elem.find("name").text or "").strip() if food_elem.find("name") is not None else ""
        mfr = (food_elem.find("mfr").text or "").strip() if food_elem.find("mfr") is not None else None

        serving_elem = food_elem.find("serving")
        serving_qty = float(serving_elem.text) if serving_elem is not None and serving_elem.text else None
        serving_unit = serving_elem.get("units") if serving_elem is not None else None

        calories = food_elem.find("calories")
        calories_total = int(calories.get("total")) if calories is not None else None
        calories_fat = int(calories.get("fat")) if calories is not None else None

        def get_text(tag, default=None):
            el = food_elem.find(tag)
            return float(el.text) if el is not None and el.text else default

        def get_int(tag, default=None):
            el = food_elem.find(tag)
            return int(el.text) if el is not None and el.text else default

        cur.execute("""
            INSERT INTO public.food (
                name, mfr, serving_qty, serving_unit,
                calories_total, calories_fat,
                total_fat, saturated_fat, cholesterol, sodium,
                carb, fiber, protein,
                vitamin_a, vitamin_c, mineral_ca, mineral_fe
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING;
        """, (
            name, mfr, serving_qty, serving_unit,
            calories_total, calories_fat,
            get_text("total-fat"), get_text("saturated-fat"), get_int("cholesterol"), get_int("sodium"),
            get_text("carb"), get_text("fiber"), get_text("protein"),
            get_int("vitamins/a"), get_int("vitamins/c"),
            get_int("minerals/ca"), get_int("minerals/fe")
        ))

    conn.commit()
    cur.close()

with DAG(
    dag_id="ingest_food",
    start_date=datetime(2026, 2, 1),
    schedule_interval="@once",
    catchup=False
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_food",
        python_callable=ingest_food_data
    )