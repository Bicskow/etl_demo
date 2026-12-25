# Movie ratings ETL

This demo uses PySpark to calculate each movie’s average rating and Apache Airflow to refresh the results every five minutes. PostgreSQL stores both the source tables and the results.

The sample data contains 100 movies and 1,000 ratings. Each row in `users.csv` represents a rating. Spark groups ratings by `movie_id`, calculates the mean, and joins the result to `movies.id`. Only movies with ratings appear in the output.

**Each run overwrites `avg_ratings`.** Use a dedicated local database for this demo.

## Set up the project

Run the commands from the repository root in Bash. The local setup uses Python 3.12, Java 21, `uv`, and PostgreSQL running on `localhost:5432`. You’ll also need `psql` and `curl`.

### Install dependencies

For a fresh clone, create the Python environment and download the PostgreSQL JDBC driver. Git ignores the virtual environment and the driver.

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install "apache-airflow==3.4.1" "apache-airflow-providers-standard==1.23.0" "pyspark==4.3.0"
mkdir -p jars
curl -fL https://jdbc.postgresql.org/download/postgresql-42.7.15.jar \
  -o jars/postgresql-42.7.15.jar
```

### Create and populate the demo database

Skip this step if `etl_pipeline` already contains the sample tables. On a fresh local PostgreSQL installation, run the following as a database administrator. The commands assume Linux with a `postgres` system account.

```bash
sudo -u postgres createuser --pwprompt etl_user
sudo -u postgres createdb --owner=etl_user etl_pipeline
```

For this local demo, enter the password configured in [transformation.py](airflow/dags/transformation.py) when prompted. The PostgreSQL login is separate from the Airflow UI login. Keep real credentials out of the source files.

Load the CSVs once as `etl_user`. The pipeline reads these tables on every run, so editing a CSV alone won’t change the results.

```bash
psql -h localhost -U etl_user -d etl_pipeline -v ON_ERROR_STOP=1 <<'SQL'
BEGIN;
CREATE TABLE movies (
    id integer PRIMARY KEY,
    name text,
    description text,
    category text
);
CREATE TABLE users (
    id integer PRIMARY KEY,
    movie_id integer REFERENCES movies(id),
    rating integer
);
\copy movies (id, name, description, category) FROM 'movies.csv' WITH (FORMAT csv, HEADER true)
\copy users (id, movie_id, rating) FROM 'users.csv' WITH (FORMAT csv, HEADER true)
COMMIT;
SQL
```

## Run the pipeline

### Scheduled runs with Airflow

Run this block from the repository root whenever you start Airflow in a new terminal.

```bash
source .venv/bin/activate
export AIRFLOW_HOME="$PWD/airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

Keep the terminal open. Visit [Airflow](http://localhost:8080), sign in as `admin`, and search for `movie_ratings_etl`. With the default local authentication setup, the generated password is in `$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated`.

The [DAG](airflow/dags/dags.py) starts unpaused on first discovery. Its single `etl_task` creates a Spark session, calls `extract`, `transform`, and `load`, then stops Spark even if a step fails. Airflow retries once after one minute, allows one active run, and skips historical runs. To run immediately, select **Trigger** in the UI.

### One run without Airflow

With the virtual environment active and PostgreSQL ready, run the [standalone exercise](04_09.py) directly. Pause the DAG first if Airflow is running so the two jobs don’t overwrite the same table concurrently.

```bash
python 04_09.py
```

## Verify the results

After a successful run, check the row count and inspect the five highest averages. The supplied data should produce **100 rows**. Spark names the calculated column `avg(rating)`, so PostgreSQL queries must quote it.

```bash
psql -h localhost -U etl_user -d etl_pipeline <<'SQL'
SELECT COUNT(*) AS rated_movies FROM avg_ratings;

SELECT id, name, "avg(rating)" AS average_rating
FROM avg_ratings
ORDER BY average_rating DESC, id
LIMIT 5;
SQL
```

## Troubleshooting

- **DAG missing from the UI** — Check that `echo "$AIRFLOW_HOME"` points to the repository’s `airflow` folder and run `airflow dags list-import-errors`. If you start services individually, run `airflow dag-processor` alongside `airflow scheduler` and `airflow api-server` with the same environment in each terminal.
- **PostgreSQL driver missing** — Check that `jars/postgresql-42.7.15.jar` exists and matches `JAR_PATH` in the transformation module.
- **Spark fails to start** — Run `java -version` in the terminal used to launch Airflow and inspect the `etl_task` log in the UI.

The numbered scripts from `04_02.py` through `04_10.py` are course exercises. Some use machine-specific paths or placeholder credentials. Start with `04_09.py` for the full local pipeline.
