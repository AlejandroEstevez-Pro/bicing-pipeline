"""Información de estaciones: raw -> bronze -> silver (una fila por estación).

El fichero trae una foto de todas las estaciones cada pocos minutos durante el mes.
En silver nos quedamos con la foto más reciente de cada estación.
"""
import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from spark_session import get_spark

RAW_DIR = Path("data/raw/info")
BRONZE_PATH = "data/bronze/station_info"
SILVER_PATH = "data/silver/stations"


def save(df, path: str, month: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_month = '{month}'")
        .partitionBy("_month")
        .save(path)
    )


def part(col: str, idx: int):
    """'02-Eixample/05-el Fort Pienc' -> 'Eixample' (idx 0) o 'el Fort Pienc' (idx 1)."""
    piece = F.split(F.col(col), "/").getItem(idx)
    return F.when(F.col(col) == "NA", None).otherwise(
        F.trim(F.regexp_replace(piece, r"^\d+-", ""))
    )


def build_stations(month: str) -> None:
    spark = get_spark("bicing-stations")

    # Bronze: tal cual, todo texto
    raw = spark.read.option("header", True).option("inferSchema", False).csv(
        str(RAW_DIR / month / "*.csv")
    )
    bronze = (
        raw.withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_month", F.lit(month))
    )
    save(bronze, BRONZE_PATH, month)

    # Silver: la foto más reciente de cada estación, con tipos y limpia
    bronze = spark.read.format("delta").load(BRONZE_PATH).filter(F.col("_month") == month)
    latest = Window.partitionBy("station_id").orderBy(F.col("last_updated").cast("long").desc())

    stations = (
        bronze.withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .select(
            F.col("station_id").cast("int").alias("station_id"),
            F.trim("name").alias("name"),
            F.col("lat").cast("double").alias("lat"),
            F.col("lon").cast("double").alias("lon"),
            F.col("altitude").cast("int").alias("altitude"),
            F.col("capacity").cast("int").alias("capacity_nominal"),
            F.lpad("post_code", 5, "0").alias("post_code"),  # 8013 -> 08013
            part("cross_street", 0).alias("district"),
            part("cross_street", 1).alias("neighborhood"),
            F.col("_month"),
        )
    )
    save(stations, SILVER_PATH, month)

    silver = spark.read.format("delta").load(SILVER_PATH).filter(F.col("_month") == month)
    print(f"Filas bronze: {bronze.count():,} | estaciones en silver: {silver.count()}")
    silver.select("station_id", "name", "altitude", "district", "neighborhood").show(5, truncate=False)
    silver.select(
        F.min("altitude").alias("alt_min"),
        F.max("altitude").alias("alt_max"),
        F.countDistinct("district").alias("distritos"),
    ).show()


if __name__ == "__main__":
    build_stations(sys.argv[1] if len(sys.argv) > 1 else "2026_10")
