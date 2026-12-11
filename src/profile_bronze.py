"""Perfilado rápido de bronze para decidir las reglas de limpieza de silver."""
from pyspark.sql import functions as F

from spark_session import get_spark

spark = get_spark("bicing-profile")
df = spark.read.format("delta").load("data/bronze/station_status").cache()
data_cols = [c for c in df.columns if not c.startswith("_")]

print(f"Filas: {df.count():,} | Estaciones: {df.select('station_id').distinct().count()}")

print("\n== Nulos o 'NA' por columna ==")
df.select([
    F.sum(F.when(F.col(c).isNull() | (F.col(c) == "NA"), 1).otherwise(0)).alias(c)
    for c in data_cols
]).show(vertical=True)

print("== Valores distintos en columnas categóricas ==")
for c in ["status", "traffic", "is_charging_station", "is_installed",
          "is_renting", "is_returning", "ttl"]:
    df.groupBy(c).count().orderBy(F.desc("count")).show(10, truncate=False)

print("== Rango de fechas ==")
df.select(
    F.from_unixtime(F.min(F.col("last_updated").cast("long"))).alias("min_updated"),
    F.from_unixtime(F.max(F.col("last_updated").cast("long"))).alias("max_updated"),
    F.from_unixtime(F.min(F.col("last_reported").cast("long"))).alias("min_reported"),
    F.from_unixtime(F.max(F.col("last_reported").cast("long"))).alias("max_reported"),
).show(truncate=False)

print("== Duplicados (misma estación y mismo last_reported) ==")
dups = df.groupBy("station_id", "last_reported").count().filter("count > 1")
print(f"Combinaciones duplicadas: {dups.count():,}")

print("== Incoherencias: mecánicas + eléctricas != total ==")
print(df.filter(
    F.col("num_bikes_available").cast("int")
    != F.col("num_bikes_available_types_mechanical").cast("int")
    + F.col("num_bikes_available_types_ebike").cast("int")
).count())