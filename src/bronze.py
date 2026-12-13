"""Carga un mes del CSV crudo en la tabla Delta de bronze, sin transformar los datos."""
import sys
from pathlib import Path

from pyspark.sql import functions as F

from spark_session import get_spark

RAW_DIR = Path("data/raw")
BRONZE_PATH = "data/bronze/station_status"


def load_month(month: str) -> None:
    spark = get_spark("bicing-bronze")
    csv_path = str(RAW_DIR / "status" / month / "*.csv")

    df = spark.read.option("header", True).option("inferSchema", False).csv(csv_path)

    # Spark interpreta los puntos como acceso a structs: los cambiamos por "_"
    df = df.toDF(*[c.replace(".", "_") for c in df.columns])

    df = (
        df.withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_month", F.lit(month))
    )

    # Idempotente: si recargas el mismo mes, se sustituye sin duplicar
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_month = '{month}'")
        .partitionBy("_month")
        .save(BRONZE_PATH)
    )

    bronze = spark.read.format("delta").load(BRONZE_PATH).filter(F.col("_month") == month)
    print(f"Filas cargadas en bronze ({month}): {bronze.count():,}")
    bronze.printSchema()


if __name__ == "__main__":
    load_month(sys.argv[1] if len(sys.argv) > 1 else "2026_10")