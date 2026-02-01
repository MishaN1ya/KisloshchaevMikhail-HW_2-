from datetime import datetime
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

def ingest_pets_data(**context):
    hook = PostgresHook(postgres_conn_id="postgres_data")
    conn = hook.get_conn()
    cur = conn.cursor()

    with open("/opt/airflow/data/pets-data.json", "r") as f:
        data = json.load(f)

    for pet in data["pets"]:
        fav_foods = pet.get("favFoods", [])
        fav_foods_clean = [s.replace("<strong>", "").replace("</strong>", "") for s in fav_foods]
        cur.execute("""
            INSERT INTO public.pets (name, species, birth_year, photo, fav_foods)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT DO NOTHING;
        """, (
            pet["name"].strip(),
            pet["species"].strip(),
            pet.get("birthYear"),
            pet.get("photo", "").strip(),
            fav_foods_clean
        ))

    conn.commit()
    cur.close()

with DAG(
    dag_id="ingest_pets",
    start_date=datetime(2026, 2, 1),
    schedule_interval="@once",
    catchup=False
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_pets",
        python_callable=ingest_pets_data
    )