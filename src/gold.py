"""Silver -> Gold: métricas de ocupación por estación y hora, con datos de cada estación."""
import sys

from pyspark.sql import functions as F

from spark_session import get_spark

SILVER_STATUS = "data/silver/station_status"
SILVER_STATIONS = "data/silver/stations"
GOLD_HOURLY = "data/gold/station_hourly"
GOLD_SUMMARY = "data/gold/station_summary"


def save(df, path: str, month: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_month = '{month}'")
        .option("mergeSchema", "true")
        .partitionBy("_month")
        .save(path)
    )


def altitude_band(col: str):
    return (
        F.when(F.col(col) < 20, "1) 0-20 m")
        .when(F.col(col) < 50, "2) 20-50 m")
        .when(F.col(col) < 100, "3) 50-100 m")
        .otherwise("4) 100+ m")
    )


def build_gold(month: str) -> None:
    spark = get_spark("bicing-gold")
    silver = spark.read.format("delta").load(SILVER_STATUS).filter(F.col("_month") == month)
    stations = (
        spark.read.format("delta").load(SILVER_STATIONS)
        .filter(F.col("_month") == month)
        .drop("_month")
    )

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
        .join(stations, "station_id", "left")
        .withColumn("altitude_band", altitude_band("altitude"))
    ).cache()

    save(hourly, GOLD_HOURLY, month)
    save(summary, GOLD_SUMMARY, month)

    print(f"Filas silver: {silver.count():,} | usadas en gold: {clean.count():,}")
    sin_info = summary.filter(F.col("name").isNull()).count()
    print(f"Estaciones sin datos de ubicación: {sin_info}")

    cols = ["station_id", "name", "district", "altitude", "capacity", "pct_empty", "pct_full"]

    print("\n== Top 10 estaciones que más tiempo pasan VACÍAS ==")
    summary.orderBy(F.desc("pct_empty")).select(*cols).show(10, truncate=30)

    print("== Top 10 estaciones que más tiempo pasan LLENAS ==")
    summary.orderBy(F.desc("pct_full")).select(*cols).show(10, truncate=30)

    print("== ¿Influye la altitud? (media por estación) ==")
    (
        summary.groupBy("altitude_band")
        .agg(
            F.count("*").alias("estaciones"),
            F.round(F.avg("pct_empty"), 3).alias("pct_empty"),
            F.round(F.avg("pct_full"), 3).alias("pct_full"),
        )
        .orderBy("altitude_band")
        .show()
    )
    print(f"Correlación altitud ~ % vacía: {summary.stat.corr('altitude', 'pct_empty'):.3f}")
    print(f"Correlación altitud ~ % llena: {summary.stat.corr('altitude', 'pct_full'):.3f}")

    print("\n== Por distrito ==")
    (
        summary.groupBy("district")
        .agg(
            F.count("*").alias("estaciones"),
            F.round(F.avg("altitude"), 0).alias("altitud_media"),
            F.round(F.avg("pct_empty"), 3).alias("pct_empty"),
            F.round(F.avg("pct_full"), 3).alias("pct_full"),
        )
        .orderBy(F.desc("pct_empty"))
        .show(truncate=False)
    )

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
