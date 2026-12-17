import os
import sys
from pathlib import Path

import psycopg
from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def main():
    if len(sys.argv) != 2:
        raise ValueError("Usage: python run_sql.py <sql_file>")

    sql_file = Path(sys.argv[1])

    if not sql_file.is_absolute():
        sql_file = BASE_DIR / sql_file

    if not sql_file.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_file}")

    sql_text = sql_file.read_text(encoding="utf-8")

    connection = psycopg.connect(
        host=os.environ["DB_HOST"],
        port=os.environ.get("DB_PORT", "5432"),
        dbname=os.environ["DB_NAME"],
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
    )

    try:
        with connection:
            with connection.cursor() as cursor:
                cursor.execute(sql_text, prepare=False)

        print(f"Successfully executed: {sql_file.name}")

    finally:
        connection.close()


if __name__ == "__main__":
    main()