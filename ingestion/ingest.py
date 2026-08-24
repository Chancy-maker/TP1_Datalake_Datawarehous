"""
Ingestion des fichiers CSV bruts du programme de fidélité aérien.

Lit chaque CSV présent dans DATA_PATH et le persiste TEL QUEL (mêmes colonnes,
mêmes valeurs, aucune transformation) dans le schéma `raw` de Postgres.
C'est la seule étape qui touche aux fichiers bruts : tout ce qui suit
(le job Spark) lit exclusivement depuis Postgres.
"""
import io
import os
import re
import sys

import pandas as pd
from sqlalchemy import create_engine

from wait_for_postgres import wait_for_postgres

DATA_PATH = os.environ.get("DATA_PATH", "/data")

# nom de fichier (sans extension) -> nom de table dans le schema raw
FILE_TO_TABLE = {
    "Customer Flight Activity": "customer_flight_activity",
    "Customer Loyalty History": "customer_loyalty_history",
    "Calendar": "calendar",
    "Airline Loyalty Data Dictionary": "data_dictionary",
}


def slugify(name: str) -> str:
    name = name.lower().strip()
    name = re.sub(r"[^a-z0-9]+", "_", name)
    return name.strip("_")


def build_engine():
    url = (
        f"postgresql+psycopg2://{os.environ['PGUSER']}:{os.environ['PGPASSWORD']}"
        f"@{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    )
    return create_engine(url)


def bulk_load(df: pd.DataFrame, engine, schema: str, table_name: str) -> None:
    """Charge un DataFrame dans Postgres via COPY (bien plus rapide que
    to_sql(method='multi') sur de gros volumes : secondes au lieu de
    minutes pour des centaines de milliers de lignes)."""
    # 1. Crée la table avec le bon schéma (mêmes colonnes/types que le CSV),
    #    sans y insérer de données.
    df.head(0).to_sql(table_name, engine, schema=schema, if_exists="replace", index=False)

    # 2. Charge les données en un seul COPY, colonne par colonne, en gardant
    #    les valeurs telles quelles (aucune transformation).
    buffer = io.StringIO()
    df.to_csv(buffer, index=False, header=False)
    buffer.seek(0)

    columns = ", ".join(f'"{c}"' for c in df.columns)
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            cur.copy_expert(
                f'COPY {schema}.{table_name} ({columns}) FROM STDIN WITH (FORMAT csv)',
                buffer,
            )
        raw_conn.commit()
    finally:
        raw_conn.close()


def main() -> None:
    if not os.path.isdir(DATA_PATH):
        print(f"ERREUR: {DATA_PATH} introuvable. Montez vos CSV bruts dans ./data "
              f"(ou définissez DATA_PATH).", file=sys.stderr)
        sys.exit(1)

    csv_files = [f for f in os.listdir(DATA_PATH) if f.lower().endswith(".csv")]
    if not csv_files:
        print(f"ERREUR: aucun fichier .csv trouvé dans {DATA_PATH}.", file=sys.stderr)
        sys.exit(1)

    wait_for_postgres()
    engine = build_engine()

    for filename in sorted(csv_files):
        stem = filename[:-4]
        table_name = FILE_TO_TABLE.get(stem, slugify(stem))
        filepath = os.path.join(DATA_PATH, filename)

        print(f"Ingestion de {filename} -> raw.{table_name}")
        # encoding='utf-8-sig' pour gérer le BOM présent dans les CSV source
        df = pd.read_csv(filepath, encoding="utf-8-sig")

        bulk_load(df, engine, "raw", table_name)
        print(f"  -> {len(df)} lignes chargées telles quelles.")

    print("Ingestion terminée.")


if __name__ == "__main__":
    main()
