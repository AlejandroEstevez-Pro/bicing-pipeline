from silver import deduplicate, transform, valid_rows

BRONZE_COLS = [
    "station_id", "num_bikes_available", "is_charging_station", "status", "traffic",
    "num_bikes_available_types_mechanical", "num_bikes_available_types_ebike",
    "num_docks_available", "last_reported", "is_installed", "is_renting",
    "is_returning", "last_updated", "ttl", "_month",
]
SNAPSHOT = 1791273601


def row(station_id="1", bikes="5", mech="3", ebike="2", docks="15",
        reported=str(SNAPSHOT - 60), updated=str(SNAPSHOT), installed="1"):
    """Fila de bronze (todo texto) con valores por defecto válidos."""
    return (station_id, bikes, "TRUE", "IN_SERVICE", "NA", mech, ebike, docks,
            reported, installed, "1", "1", updated, "0", "2026_10")


def silver_from(spark, *rows):
    return transform(spark.createDataFrame(list(rows), BRONZE_COLS))


def test_tipos_y_columnas_descartadas(spark):
    df = silver_from(spark, row())
    tipos = dict(df.dtypes)
    assert tipos["bikes_available"] == "int"
    assert tipos["is_installed"] == "boolean"
    assert tipos["snapshot_at"] == "timestamp"
    for col in ["traffic", "ttl", "is_charging_station"]:
        assert col not in df.columns


def test_booleanos(spark):
    r = silver_from(spark, row(installed="0")).first()
    assert r.is_installed is False
    assert r.is_renting is True


def test_capacidad_y_ocupacion(spark):
    r = silver_from(spark, row(bikes="5", mech="3", ebike="2", docks="15")).first()
    assert r.capacity == 20
    assert r.occupancy_rate == 0.25


def test_ocupacion_nula_si_capacidad_cero(spark):
    r = silver_from(spark, row(bikes="0", mech="0", ebike="0", docks="0")).first()
    assert r.occupancy_rate is None


def test_marca_desactualizada(spark):
    vieja = row(station_id="1", reported=str(SNAPSHOT - 7200))  # 2 h sin informar
    reciente = row(station_id="2", reported=str(SNAPSHOT - 60))  # 1 min
    resultado = {r.station_id: r.is_stale for r in silver_from(spark, vieja, reciente).collect()}
    assert resultado == {1: True, 2: False}


def test_marca_incoherencia_de_bicis(spark):
    r = silver_from(spark, row(bikes="5", mech="3", ebike="1")).first()
    assert r.bikes_mismatch is True


def test_rechaza_filas_imposibles(spark):
    df = silver_from(
        spark,
        row(station_id="1"),               # válida
        row(station_id="NA"),              # sin id
        row(station_id="3", bikes="-1"),   # negativa
    )
    assert [r.station_id for r in valid_rows(df).collect()] == [1]


def test_deduplica_misma_estacion_misma_foto(spark):
    df = silver_from(
        spark,
        row(station_id="1", updated=str(SNAPSHOT)),
        row(station_id="1", updated=str(SNAPSHOT)),        # duplicado real
        row(station_id="1", updated=str(SNAPSHOT + 300)),  # otra foto: se queda
    )
    assert deduplicate(df).count() == 2