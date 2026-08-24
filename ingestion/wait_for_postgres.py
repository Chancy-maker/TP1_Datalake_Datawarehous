import os
import time
import psycopg2


def wait_for_postgres(max_attempts: int = 30, delay_seconds: int = 2) -> None:
    """Bloque jusqu'à ce que Postgres accepte les connexions."""
    conn_params = dict(
        host=os.environ["PGHOST"],
        port=os.environ["PGPORT"],
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
    )
    for attempt in range(1, max_attempts + 1):
        try:
            conn = psycopg2.connect(**conn_params)
            conn.close()
            print("Postgres est prêt.")
            return
        except psycopg2.OperationalError:
            print(f"Postgres pas encore prêt (tentative {attempt}/{max_attempts})...")
            time.sleep(delay_seconds)
    raise RuntimeError("Postgres n'a pas répondu à temps.")
