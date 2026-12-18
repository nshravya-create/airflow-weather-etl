"""Daily weather ETL: API -> clean -> MySQL.

Needs: apache-airflow-providers-mysql and an Airflow connection
called "mysql_default" that points to your database.
"""
import json
from datetime import datetime
from urllib.request import urlopen

from airflow.sdk import dag, task
from airflow.providers.mysql.hooks.mysql import MySqlHook

URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=17.97&longitude=79.59"  # Warangal
    "&daily=temperature_2m_max,temperature_2m_min,precipitation_sum"
    "&timezone=Asia%2FKolkata"
)


@dag(start_date=datetime(2026, 12, 1), schedule="@daily", catchup=False)
def weather_etl():
    @task(retries=2)
    def extract():
        with urlopen(URL, timeout=30) as response:
            return json.load(response)["daily"]

    @task
    def transform(daily):
        rows = zip(
            daily["time"],
            daily["temperature_2m_max"],
            daily["temperature_2m_min"],
            daily["precipitation_sum"],
        )
        return [list(row) for row in rows if None not in row]

    @task
    def load(rows):
        hook = MySqlHook(mysql_conn_id="mysql_default")
        hook.run(
            "CREATE TABLE IF NOT EXISTS weather "
            "(day DATE PRIMARY KEY, max_c FLOAT, min_c FLOAT, rain_mm FLOAT)"
        )
        # replace by day, so re-runs do not create duplicates
        con = hook.get_conn()
        cursor = con.cursor()
        cursor.executemany(
            "REPLACE INTO weather VALUES (%s, %s, %s, %s)", rows
        )
        con.commit()
        con.close()

    load(transform(extract()))


weather_etl()
