"""
Job Spark : couche GOLD.

Lit les tables nettoyées (schema `silver`), calcule les tables d'agrégation
répondant aux 3 insights métier, les écrit dans le schema `gold` pour
restitution dans le dashboard Streamlit.

Insights traités :
  1. Impact de la campagne "2018 Promotion" sur les inscriptions
     (brutes / nettes)
  2. Profils démographiques les plus réceptifs à la campagne
  3. Impact de la campagne sur les vols réservés durant l'été
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import build_spark, jdbc_config, read_table, write_table

SUMMER_MONTHS = [6, 7, 8]


# ---------------------------------------------------------------------------
# Insight 1 : inscriptions brutes / nettes, impact de la campagne
# ---------------------------------------------------------------------------
def compute_enrollment_impact(loyalty):
    gross_by_month_type = (
        loyalty.filter(F.col("enrollment_year").isNotNull())
        .groupBy("enrollment_year", "enrollment_month", "enrollment_type")
        .agg(F.count("*").alias("gross_enrollments"))
        .withColumnRenamed("enrollment_year", "year")
        .withColumnRenamed("enrollment_month", "month")
    )

    gross_total_by_month = gross_by_month_type.groupBy("year", "month").agg(
        F.sum("gross_enrollments").alias("gross_total")
    )

    cancellations_by_month = (
        loyalty.filter(F.col("cancellation_year").isNotNull())
        .groupBy("cancellation_year", "cancellation_month")
        .agg(F.count("*").alias("cancellations"))
        .withColumnRenamed("cancellation_year", "year")
        .withColumnRenamed("cancellation_month", "month")
    )

    net_by_month = (
        gross_total_by_month.join(cancellations_by_month, on=["year", "month"], how="full_outer")
        .fillna(0, subset=["gross_total", "cancellations"])
        .withColumn("net_new_members", F.col("gross_total") - F.col("cancellations"))
        .orderBy("year", "month")
    )
    window = Window.orderBy("year", "month").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    net_by_month = net_by_month.withColumn(
        "cumulative_net_members", F.sum("net_new_members").over(window)
    )

    gross_by_year_type = (
        loyalty.filter(F.col("enrollment_year").isNotNull())
        .groupBy("enrollment_year", "enrollment_type")
        .agg(F.count("*").alias("gross_enrollments"))
        .withColumnRenamed("enrollment_year", "year")
        .orderBy("year", "enrollment_type")
    )

    churn_by_cohort = (
        loyalty.filter(F.col("enrollment_year") == 2018)
        .withColumn("is_cancelled", (~F.col("is_active")).cast("int"))
        .groupBy("enrollment_type")
        .agg(
            F.count("*").alias("members_enrolled_2018"),
            F.sum("is_cancelled").alias("members_cancelled_since"),
        )
        .withColumn(
            "churn_rate",
            F.round(F.col("members_cancelled_since") / F.col("members_enrolled_2018"), 4),
        )
    )

    return {
        "enrollment_gross_net_by_month": net_by_month,
        "enrollment_gross_by_year_type": gross_by_year_type,
        "enrollment_2018_churn_by_type": churn_by_cohort,
    }


# ---------------------------------------------------------------------------
# Insight 2 : profils démographiques les plus réceptifs à la campagne
# ---------------------------------------------------------------------------
def compute_demographic_adoption(loyalty):
    cohort_2018 = loyalty.filter(F.col("enrollment_year") == 2018)
    total_by_type = (
        cohort_2018.groupBy("enrollment_type")
        .agg(F.count("*").alias("total"))
        .collect()
    )
    totals = {row["enrollment_type"]: row["total"] for row in total_by_type}

    dimensions = ["gender", "education", "marital_status", "province"]
    tables = []
    for dim in dimensions:
        counts = cohort_2018.groupBy(dim, "enrollment_type").agg(F.count("*").alias("members"))
        counts = counts.withColumn("dimension", F.lit(dim)).withColumnRenamed(dim, "value")
        tables.append(counts.select("dimension", "value", "enrollment_type", "members"))

    long_table = tables[0]
    for t in tables[1:]:
        long_table = long_table.unionByName(t)

    pivoted = (
        long_table.groupBy("dimension", "value")
        .pivot("enrollment_type", ["Standard", "2018 Promotion"])
        .agg(F.first("members"))
        .fillna(0)
    )
    standard_total = totals.get("Standard", 1) or 1
    promo_total = totals.get("2018 Promotion", 1) or 1
    pivoted = (
        pivoted.withColumnRenamed("Standard", "standard_members")
        .withColumnRenamed("2018 Promotion", "promotion_members")
        .withColumn("standard_share", F.round(F.col("standard_members") / F.lit(standard_total), 4))
        .withColumn("promotion_share", F.round(F.col("promotion_members") / F.lit(promo_total), 4))
        .withColumn(
            "promotion_lift",
            F.round(
                F.when(F.col("standard_share") > 0, F.col("promotion_share") / F.col("standard_share")),
                3,
            ),
        )
        .orderBy("dimension", F.desc("promotion_lift"))
    )
    return {"demographic_adoption_2018": pivoted}


# ---------------------------------------------------------------------------
# Insight 3 : impact de la campagne sur les vols réservés durant l'été
# ---------------------------------------------------------------------------
def compute_summer_flight_impact(flights, loyalty):
    flights_with_profile = flights.join(
        loyalty.select("loyalty_number", "enrollment_type", "enrollment_year"),
        on="loyalty_number",
        how="left",
    )
    summer_flights = flights_with_profile.filter(F.col("month").isin(SUMMER_MONTHS))

    by_year_type = (
        summer_flights.groupBy("year", "enrollment_type")
        .agg(
            F.sum("total_flights").alias("summer_total_flights"),
            F.sum("distance").alias("summer_total_distance"),
            F.countDistinct("loyalty_number").alias("members"),
        )
        .withColumn(
            "avg_flights_per_member",
            F.round(F.col("summer_total_flights") / F.col("members"), 2),
        )
        .orderBy("year", "enrollment_type")
    )

    by_year_overall = (
        summer_flights.groupBy("year")
        .agg(
            F.sum("total_flights").alias("summer_total_flights"),
            F.sum("distance").alias("summer_total_distance"),
            F.countDistinct("loyalty_number").alias("members"),
        )
        .withColumn(
            "avg_flights_per_member",
            F.round(F.col("summer_total_flights") / F.col("members"), 2),
        )
        .orderBy("year")
    )

    return {
        "summer_flights_by_year_type": by_year_type,
        "summer_flights_by_year_overall": by_year_overall,
    }


def main():
    spark = build_spark("airline-loyalty-gold")
    spark.sparkContext.setLogLevel("WARN")
    jdbc_url, props = jdbc_config()

    print("Lecture des tables silver (nettoyées)...")
    flights = read_table(spark, jdbc_url, props, "silver", "customer_flight_activity")
    loyalty = read_table(spark, jdbc_url, props, "silver", "customer_loyalty_history")

    flights.cache()
    loyalty.cache()

    results = {}
    results.update(compute_enrollment_impact(loyalty))
    results.update(compute_demographic_adoption(loyalty))
    results.update(compute_summer_flight_impact(flights, loyalty))

    print("Écriture des résultats dans le schema gold...")
    for table_name, df in results.items():
        write_table(df, jdbc_url, props, "gold", table_name)

    print("Job gold terminé avec succès.")
    spark.stop()


if __name__ == "__main__":
    main()
