"""Silver -> Gold: métricas de ocupación por estación y hora."""
import sys

from pyspark.sql import functions as F

from spark_session import get_spark

SILVER_PATH = "data/silver/station_status"
GOLD_HOURLY = "data/gold/station_hourly"
GOLD_SUMMARY = "data/gold/station_summary"


def save(df, path: str, month: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_month = '{month}'")
        .partitionBy("_month")
        .save(path)
    )


def build_gold(month: str) -> None:
    spark = get_spark("bicing-gold")
    silver = spark.read.format("delta").load(SILVER_PATH).filter(F.col("_month") == month)

    # Solo filas fiables: en servicio, instalada, no desactualizada y coherente
    clean = (
        silver.filter(
            (F.col("status") == "IN_SERVICE")
            & F.col("is_installed")
            & ~F.col("is_stale")
            & ~F.col("bikes_mismatch")
        )
        .withColumn("hour", F.hour("snapshot_at"))
        .withColumn("is_weekend", F.dayofweek("snapshot_at").isin(1, 7))
        .withColumn("is_empty", (F.col("bikes_available") == 0).cast("int"))
        .withColumn("is_full", (F.col("docks_available") == 0).cast("int"))
    ).cache()

    metrics = [
        F.count("*").alias("n_snapshots"),
        F.round(F.avg("occupancy_rate"), 4).alias("avg_occupancy"),
        F.round(F.avg("is_empty"), 4).alias("pct_empty"),
        F.round(F.avg("is_full"), 4).alias("pct_full"),
    ]

    hourly = clean.groupBy("_month", "station_id", "is_weekend", "hour").agg(*metrics)

    summary = (
        clean.groupBy("_month", "station_id")
        .agg(F.max("capacity").alias("capacity"), *metrics)
        .withColumn("pct_unusable", F.round(F.col("pct_empty") + F.col("pct_full"), 4))
    )

    save(hourly, GOLD_HOURLY, month)
    save(summary, GOLD_SUMMARY, month)

    print(f"Filas silver: {silver.count():,} | usadas en gold: {clean.count():,}")

    print("\n== Top 10 estaciones que más tiempo pasan VACÍAS ==")
    summary.orderBy(F.desc("pct_empty")).select(
        "station_id", "capacity", "pct_empty", "pct_full").show(10)

    print("== Top 10 estaciones que más tiempo pasan LLENAS ==")
    summary.orderBy(F.desc("pct_full")).select(
        "station_id", "capacity", "pct_empty", "pct_full").show(10)

    print("== Laborables: % medio de estaciones vacías por hora ==")
    (
        hourly.filter(~F.col("is_weekend"))
        .groupBy("hour")
        .agg(F.round(F.avg("pct_empty"), 3).alias("pct_empty"),
             F.round(F.avg("pct_full"), 3).alias("pct_full"))
        .orderBy("hour")
        .show(24)
    )


if __name__ == "__main__":
    build_gold(sys.argv[1] if len(sys.argv) > 1 else "2026_10")