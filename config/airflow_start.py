import os
import sys

from sqlalchemy.engine import URL

connection_url = URL.create(
    drivername="postgresql+psycopg2",
    username=os.environ["DB_USER"],
    password=os.environ["DB_PASSWORD"],
    host="host.docker.internal",
    port=5432,
    database="airflow",
)

os.environ["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] = (
    connection_url.render_as_string(hide_password=True)
)

os.execvp("airflow", ["airflow", "standalone"])
