# Weather ETL Pipeline with Apache Airflow

A small data pipeline that runs every day. It gets the weather forecast for Warangal from a public API, cleans it and loads it into MySQL.

## What it does

```
extract  ->  transform  ->  load
```

| Task | What happens |
|------|--------------|
| `extract` | Calls the [Open-Meteo](https://open-meteo.com/) API (no key needed) for daily max/min temperature and rainfall. Retries twice if the call fails. |
| `transform` | Joins the API's lists into rows and drops any row with missing values. |
| `load` | Creates the `weather` table if needed and writes the rows to MySQL using `REPLACE`, so running again never creates duplicates. |

## Tech

- Apache Airflow 3.4.1 (TaskFlow API, `@dag` / `@task`)
- Python 3.12
- MySQL, accessed through Airflow's `MySqlHook`
- Runs on Ubuntu under WSL

## Table

```sql
CREATE TABLE weather (
  day DATE PRIMARY KEY,
  max_c FLOAT,
  min_c FLOAT,
  rain_mm FLOAT
);
```

## How to run it

1. Install Airflow in a virtual environment, using the official constraints file for your Python version, plus the MySQL provider:
   ```bash
   pip install "apache-airflow==3.4.1" apache-airflow-providers-mysql --constraint "<constraints-url>"
   ```
2. Create a MySQL database, for example `weather_db`, and a user that can use it.
3. Copy `weather_etl_dag.py` into `~/airflow/dags/`.
4. Start Airflow with `airflow standalone` and open `http://localhost:8080`.
5. In **Admin -> Connections**, add a connection with ID `mysql_default` (type MySQL) with your host, user, password, port and database name in **Schema**.
6. Turn on the `weather_etl` DAG and trigger it.
7. Check the result: `SELECT * FROM weather_db.weather;`

No passwords are stored in this repository. The database login lives in the Airflow connection.

## Problems I ran into and fixed

- **`ModuleNotFoundError: airflow.providers.mysql`**: the MySQL provider was not installed. Installing it with the same constraints file fixed it.
- **`Access denied for user`**: the password in the Airflow connection did not match the MySQL user's password.
- **`No database selected`**: the connection's Schema field was empty.
- **WSL cannot reach MySQL on Windows**: used the Windows host address instead of `localhost`, and created a user allowed to connect from another host.

## Possible next steps

- Add a data quality check task that fails if no rows were loaded
- Pull several cities using dynamic task mapping
- Send an alert when a task fails

![DAG run](dag_run.png)
