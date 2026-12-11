"""Bronze -> Silver: tipos, limpieza, deduplicado y flags de calidad."""
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark_session import get_spark

BRONZE_PATH = "data/bronze/station_status"
SILVER_PATH = "data/silver/station_status"
STALE_SECONDS = 3600  # más de 1 h sin informar = lectura desactualizada


def to_bool(col: str):
    return F.upper(F.col(col)).isin("1", "TRUE")


def transform(bronze: DataFrame) -> DataFrame:
    """Tipos, nombres claros, columnas derivadas y flags. No filtra nada."""
    df = bronze.select(
        F.col("station_id").cast("int").alias("station_id"),
        F.col("status"),
        F.col("num_bikes_available").cast("int").alias("bikes_available"),
        F.col("num_bikes_available_types_mechanical").cast("int").alias("bikes_mechanical"),
        F.col("num_bikes_available_types_ebike").cast("int").alias("bikes_ebike"),
        F.col("num_docks_available").cast("int").alias("docks_available"),
        to_bool("is_installed").alias("is_installed"),
        to_bool("is_renting").alias("is_renting"),
        to_bool("is_returning").alias("is_returning"),
        F.col("last_reported").cast("long").alias("reported_epoch"),
        F.col("last_updated").cast("long").alias("snapshot_epoch"),
        F.col("_month"),
    )
    return (
        df.withColumn("reported_at", F.col("reported_epoch").cast("timestamp"))
        .withColumn("snapshot_at", F.col("snapshot_epoch").cast("timestamp"))
        .withColumn("capacity", F.col("bikes_available") + F.col("docks_available"))
        .withColumn(
            "occupancy_rate",
            F.when(F.col("capacity") > 0,
                   F.round(F.col("bikes_available") / F.col("capacity"), 4)),
        )
        .withColumn("is_stale",
                    (F.col("snapshot_epoch") - F.col("reported_epoch")) > STALE_SECONDS)
        .withColumn("bikes_mismatch",
                    F.col("bikes_available")
                    != F.col("bikes_mechanical") + F.col("bikes_ebike"))
        .drop("reported_epoch", "snapshot_epoch")
    )


def valid_rows(df: DataFrame) -> DataFrame:
    """Quita filas imposibles: sin id o con conteos negativos."""
    valid = F.coalesce(
        F.col("station_id").isNotNull()
        & (F.col("bikes_available") >= 0)
        & (F.col("docks_available") >= 0),
        F.lit(False),
    )
    return df.filter(valid)


def deduplicate(df: DataFrame) -> DataFrame:
    """Duplicado real = misma estación en la misma foto."""
    return df.dropDuplicates(["station_id", "snapshot_at"])


def build_silver(month: str) -> None:
    spark = get_spark("bicing-silver")
    bronze = spark.read.format("delta").load(BRONZE_PATH).filter(F.col("_month") == month)

    df = transform(bronze).cache()
    total = df.count()
    df_valid = valid_rows(df)
    rejected = total - df_valid.count()
    silver = deduplicate(df_valid).cache()
    silver_rows = silver.count()

    (
        silver.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_month = '{month}'")
        .partitionBy("_month")
        .save(SILVER_PATH)
    )

    print(f"Bronze:               {total:,}")
    print(f"Rechazadas:           {rejected:,}")
    print(f"Duplicados quitados:  {total - rejected - silver_rows:,}")
    print(f"Silver:               {silver_rows:,}")
    print(f"  marcadas is_stale:       {silver.filter('is_stale').count():,}")
    print(f"  marcadas bikes_mismatch: {silver.filter('bikes_mismatch').count():,}")


if __name__ == "__main__":
    build_silver(sys.argv[1] if len(sys.argv) > 1 else "2026_10")