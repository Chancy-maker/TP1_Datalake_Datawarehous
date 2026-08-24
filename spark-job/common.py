"""
Utilitaires partagés par les jobs Spark silver et gold : session Spark
connectée au cluster, configuration JDBC vers Postgres, lecture/écriture
de tables entre schémas.
"""
import os

from pyspark.sql import SparkSession


def snake_case_columns(df):
    for c in df.columns:
        new_c = c.strip().lower().replace(" ", "_")
        if new_c != c:
            df = df.withColumnRenamed(c, new_c)
    return df


def build_spark(app_name: str):
    master_url = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")
    return SparkSession.builder.appName(app_name).master(master_url).getOrCreate()


def jdbc_config():
    url = f"jdbc:postgresql://{os.environ['PGHOST']}:{os.environ['PGPORT']}/{os.environ['PGDATABASE']}"
    props = {
        "user": os.environ["PGUSER"],
        "password": os.environ["PGPASSWORD"],
        "driver": "org.postgresql.Driver",
    }
    return url, props


def read_table(spark, jdbc_url, props, schema: str, table: str):
    df = spark.read.jdbc(jdbc_url, f"{schema}.{table}", properties=props)
    return snake_case_columns(df)


def write_table(df, jdbc_url, props, schema: str, table: str):
    df.write.jdbc(jdbc_url, f"{schema}.{table}", mode="overwrite", properties=props)
    print(f"  -> écrit {schema}.{table} ({df.count()} lignes)")
