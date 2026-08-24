"""
Job Spark : couche SILVER.

Lit les tables brutes (schema `raw`), applique des règles de nettoyage et
de validation explicites, écrit les tables nettoyées dans le schema
`silver`. Chaque règle de nettoyage est comptabilisée et publiée dans
`gold.data_quality_report` pour traçabilité (visible dans le dashboard).

Règles appliquées :
- customer_loyalty_history :
    * suppression des lignes sans clé (loyalty_number NULL)
    * déduplication sur loyalty_number (une ligne par membre)
    * nettoyage des chaînes (trim), code postal en majuscules
    * typage strict (salary/clv en double, années/mois en int)
    * salaires négatifs -> NULL (valeurs aberrantes connues du dataset)
    * CLV négative -> NULL
    * dates de résiliation antérieures à la date d'inscription -> corrigées
      (résiliation annulée, membre considéré actif)
    * ajout d'un flag is_active
- customer_flight_activity :
    * suppression des lignes sans clé (loyalty_number/year/month NULL)
    * déduplication des lignes strictement identiques
    * typage strict (int/double)
    * suppression des lignes avec month hors 1-12 ou year hors plage plausible
    * valeurs négatives (vols, distance, points) -> ramenées à 0
    * suppression des lignes orphelines (loyalty_number absent de silver
      customer_loyalty_history)
- calendar :
    * déduplication sur Date
    * typage en date
"""
from pyspark.sql import functions as F

from common import build_spark, jdbc_config, read_table, write_table

VALID_YEAR_RANGE = (2000, 2035)


def clean_loyalty_history(raw_loyalty):
    raw_count = raw_loyalty.count()

    df = raw_loyalty.filter(F.col("loyalty_number").isNotNull())
    dropped_null_pk = raw_count - df.count()

    before = df.count()
    df = df.dropDuplicates(["loyalty_number"])
    dropped_dupes = before - df.count()
    df = df.cache()

    string_cols = [
        "country", "province", "city", "gender", "education",
        "marital_status", "loyalty_card", "enrollment_type", "postal_code",
    ]
    for c in string_cols:
        df = df.withColumn(c, F.trim(F.col(c)))
    df = df.withColumn("postal_code", F.upper(F.col("postal_code")))

    df = (
        df.withColumn("salary", F.col("salary").cast("double"))
        .withColumn("clv", F.col("clv").cast("double"))
        .withColumn("enrollment_year", F.col("enrollment_year").cast("int"))
        .withColumn("enrollment_month", F.col("enrollment_month").cast("int"))
        .withColumn("cancellation_year", F.col("cancellation_year").cast("int"))
        .withColumn("cancellation_month", F.col("cancellation_month").cast("int"))
    )

    negative_salary_count = df.filter(F.col("salary") < 0).count()
    df = df.withColumn("salary", F.when(F.col("salary") < 0, None).otherwise(F.col("salary")))

    negative_clv_count = df.filter(F.col("clv") < 0).count()
    df = df.withColumn("clv", F.when(F.col("clv") < 0, None).otherwise(F.col("clv")))

    bad_cancel_mask = (
        F.col("cancellation_year").isNotNull()
        & (
            (F.col("cancellation_year") < F.col("enrollment_year"))
            | (
                (F.col("cancellation_year") == F.col("enrollment_year"))
                & (F.col("cancellation_month") < F.col("enrollment_month"))
            )
        )
    )
    df = df.withColumn("_bad_cancel", bad_cancel_mask)
    inconsistent_cancel_count = df.filter(F.col("_bad_cancel")).count()
    df = (
        df.withColumn("cancellation_year", F.when(F.col("_bad_cancel"), F.lit(None)).otherwise(F.col("cancellation_year")))
        .withColumn("cancellation_month", F.when(F.col("_bad_cancel"), F.lit(None)).otherwise(F.col("cancellation_month")))
        .drop("_bad_cancel")
    )

    df = df.withColumn("is_active", F.col("cancellation_year").isNull())

    final_count = df.count()
    dq_rows = [
        ("customer_loyalty_history", "lignes brutes", raw_count),
        ("customer_loyalty_history", "clé nulle supprimée (loyalty_number)", dropped_null_pk),
        ("customer_loyalty_history", "doublons loyalty_number supprimés", dropped_dupes),
        ("customer_loyalty_history", "salaires négatifs corrigés (-> NULL)", negative_salary_count),
        ("customer_loyalty_history", "CLV négatives corrigées (-> NULL)", negative_clv_count),
        ("customer_loyalty_history", "dates de résiliation incohérentes corrigées", inconsistent_cancel_count),
        ("customer_loyalty_history", "lignes silver finales", final_count),
    ]
    return df, dq_rows


def clean_flight_activity(raw_flights, silver_loyalty):
    raw_count = raw_flights.count()

    df = raw_flights.filter(
        F.col("loyalty_number").isNotNull() & F.col("year").isNotNull() & F.col("month").isNotNull()
    )
    dropped_null_keys = raw_count - df.count()

    before = df.count()
    df = df.dropDuplicates()
    dropped_exact_dupes = before - df.count()
    df = df.cache()

    df = (
        df.withColumn("year", F.col("year").cast("int"))
        .withColumn("month", F.col("month").cast("int"))
        .withColumn("total_flights", F.col("total_flights").cast("int"))
        .withColumn("distance", F.col("distance").cast("int"))
        .withColumn("points_accumulated", F.col("points_accumulated").cast("double"))
        .withColumn("points_redeemed", F.col("points_redeemed").cast("double"))
        .withColumn("dollar_cost_points_redeemed", F.col("dollar_cost_points_redeemed").cast("double"))
    )

    before = df.count()
    df = df.filter(
        (F.col("month") >= 1) & (F.col("month") <= 12)
        & (F.col("year") >= VALID_YEAR_RANGE[0]) & (F.col("year") <= VALID_YEAR_RANGE[1])
    )
    dropped_invalid_dates = before - df.count()

    numeric_cols = ["total_flights", "distance", "points_accumulated", "points_redeemed", "dollar_cost_points_redeemed"]
    negative_counts = {}
    for c in numeric_cols:
        negative_counts[c] = df.filter(F.col(c) < 0).count()
        df = df.withColumn(c, F.when(F.col(c) < 0, 0).otherwise(F.col(c)))

    before = df.count()
    df = df.join(silver_loyalty.select("loyalty_number"), on="loyalty_number", how="inner")
    dropped_orphan_fk = before - df.count()

    final_count = df.count()
    dq_rows = [
        ("customer_flight_activity", "lignes brutes", raw_count),
        ("customer_flight_activity", "clés nulles supprimées", dropped_null_keys),
        ("customer_flight_activity", "doublons exacts supprimés", dropped_exact_dupes),
        ("customer_flight_activity", "dates invalides supprimées (month/year hors plage)", dropped_invalid_dates),
        *[
            ("customer_flight_activity", f"valeurs négatives corrigées (-> 0) : {c}", negative_counts[c])
            for c in numeric_cols
        ],
        ("customer_flight_activity", "lignes orphelines supprimées (loyalty_number inconnu)", dropped_orphan_fk),
        ("customer_flight_activity", "lignes silver finales", final_count),
    ]
    return df, dq_rows


def clean_calendar(raw_calendar):
    raw_count = raw_calendar.count()

    before = raw_count
    df = raw_calendar.dropDuplicates(["date"])
    dropped_dupes = before - df.count()

    df = (
        df.withColumn("date", F.to_date("date"))
        .withColumn("start_of_year", F.to_date("start_of_year"))
        .withColumn("start_of_quarter", F.to_date("start_of_quarter"))
        .withColumn("start_of_month", F.to_date("start_of_month"))
        .filter(F.col("date").isNotNull())
    )

    final_count = df.count()
    dq_rows = [
        ("calendar", "lignes brutes", raw_count),
        ("calendar", "doublons de dates supprimés", dropped_dupes),
        ("calendar", "lignes silver finales", final_count),
    ]
    return df, dq_rows


def main():
    spark = build_spark("airline-loyalty-silver")
    spark.sparkContext.setLogLevel("WARN")
    jdbc_url, props = jdbc_config()

    print("Lecture des tables brutes (raw)...")
    raw_loyalty = read_table(spark, jdbc_url, props, "raw", "customer_loyalty_history").cache()
    raw_flights = read_table(spark, jdbc_url, props, "raw", "customer_flight_activity").cache()
    raw_calendar = read_table(spark, jdbc_url, props, "raw", "calendar").cache()

    print("Nettoyage customer_loyalty_history...")
    silver_loyalty, dq_loyalty = clean_loyalty_history(raw_loyalty)
    silver_loyalty.cache()

    print("Nettoyage customer_flight_activity...")
    silver_flights, dq_flights = clean_flight_activity(raw_flights, silver_loyalty)

    print("Nettoyage calendar...")
    silver_calendar, dq_calendar = clean_calendar(raw_calendar)

    print("Écriture des tables silver...")
    write_table(silver_loyalty, jdbc_url, props, "silver", "customer_loyalty_history")
    write_table(silver_flights, jdbc_url, props, "silver", "customer_flight_activity")
    write_table(silver_calendar, jdbc_url, props, "silver", "calendar")

    print("Écriture du rapport qualité (gold.data_quality_report)...")
    all_dq_rows = dq_loyalty + dq_flights + dq_calendar
    dq_df = spark.createDataFrame(all_dq_rows, ["table_source", "regle_de_nettoyage", "valeur"])
    write_table(dq_df, jdbc_url, props, "gold", "data_quality_report")

    print("Job silver terminé avec succès.")
    spark.stop()


if __name__ == "__main__":
    main()
