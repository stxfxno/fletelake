"""Tests de las reglas de calidad Bronze -> Silver."""

from jobs.bronze_to_silver import (
    clean_camiones,
    clean_combustible,
    clean_gastos,
    clean_rutas,
    clean_viajes,
)
from jobs.common.schemas import BRONZE_SCHEMAS


def bronze(spark, table, rows):
    return spark.createDataFrame(rows, BRONZE_SCHEMAS[table])


def reglas(quarantine):
    return sorted(r["regla_fallida"] for r in quarantine.collect())


def test_camiones_con_placa_duplicada_van_a_cuarentena(spark):
    df = bronze(
        spark,
        "camiones",
        [
            ("C001", "abc-123", "Volvo", "20", "2020"),
            ("C002", "ABC-123", "Scania", "25", "2019"),
            ("C003", "XYZ-999", "Hino", "15", "2021"),
        ],
    )
    valid, quarantine = clean_camiones(df)
    assert [r["camion_id"] for r in valid.collect()] == ["C003"]
    assert reglas(quarantine) == ["placa_unica", "placa_unica"]


def test_rutas_sin_km_van_a_cuarentena(spark):
    df = bronze(spark, "rutas", [("R001", "lima", "ica", "300"), ("R002", "Lima", "Puno", None)])
    valid, quarantine = clean_rutas(df)
    assert valid.collect()[0]["origen"] == "Lima"
    assert reglas(quarantine) == ["km_valido"]


def test_viajes_deduplica_y_valida_fechas_y_referencias(spark):
    camiones = spark.createDataFrame([("C001",)], "camion_id string")
    rutas = spark.createDataFrame([("R001",)], "ruta_id string")
    df = bronze(
        spark,
        "viajes",
        [
            ("V1", "C001", "R001", "2026-03-01 08:00:00", "2026-03-01 20:00:00", "10", "5000"),
            ("V1", "C001", "R001", "2026-03-01 08:00:00", "2026-03-01 20:00:00", "10", "5000"),  # duplicado
            ("V2", "C001", "R001", "2026-03-02 08:00:00", "2026-03-02 03:00:00", "10", "5000"),  # llega antes
            ("V3", "C999", "R001", "2026-03-03 08:00:00", "2026-03-03 20:00:00", "10", "5000"),  # camión no existe
            ("V4", "C001", "R009", "2026-03-04 08:00:00", "2026-03-04 20:00:00", "10", "5000"),  # ruta no existe
        ],
    )
    valid, quarantine = clean_viajes(df, camiones, rutas)
    assert [r["viaje_id"] for r in valid.collect()] == ["V1"]
    assert reglas(quarantine) == ["camion_existe", "llegada_despues_de_salida", "ruta_existe"]


def test_gastos_rechaza_montos_negativos_y_fechas_en_texto(spark):
    viajes = spark.createDataFrame([("V1",)], "viaje_id string")
    df = bronze(
        spark,
        "gastos",
        [
            ("G1", "V1", "Peaje", "45.5", "2026-03-01"),
            ("G2", "V1", "peaje", "-10", "2026-03-01"),
            ("G3", "V1", "viaticos", "80", "01 de March 2026"),
            ("G4", "V9", "viaticos", "80", "2026-03-01"),
        ],
    )
    valid, quarantine = clean_gastos(df, viajes)
    row = valid.collect()[0]
    assert (row["gasto_id"], row["tipo"]) == ("G1", "peaje")
    assert reglas(quarantine) == ["fecha_valida", "monto_positivo", "viaje_existe"]


def test_combustible_rechaza_galones_en_cero_y_precios_fuera_de_rango(spark):
    camiones = spark.createDataFrame([("C001",)], "camion_id string")
    df = bronze(
        spark,
        "combustible",
        [
            ("F1", "C001", "2026-03-01", "60", "17.5"),
            ("F2", "C001", "2026-03-01", "0", "17.5"),
            ("F3", "C001", "2026-03-01", "60", "175"),
            ("F4", "C999", "2026-03-01", "60", "17.5"),
        ],
    )
    valid, quarantine = clean_combustible(df, camiones)
    assert [r["carga_id"] for r in valid.collect()] == ["F1"]
    assert reglas(quarantine) == ["camion_existe", "galones_positivos", "precio_razonable"]
