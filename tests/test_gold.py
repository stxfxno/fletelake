"""Tests de los KPIs Silver -> Gold."""

from datetime import date, datetime

import pytest
from chispa import assert_df_equality

from jobs.silver_to_gold import (
    costo_por_km_ruta,
    gasto_por_tipo,
    margen_por_viaje,
    rendimiento_camion,
)


@pytest.fixture
def silver(spark):
    viajes = spark.createDataFrame(
        [
            ("V1", "C001", "R001", datetime(2026, 3, 1, 8), datetime(2026, 3, 1, 20), 10.0, 5000.0),
            ("V2", "C001", "R001", datetime(2026, 3, 5, 8), datetime(2026, 3, 5, 20), 10.0, 4000.0),
        ],
        "viaje_id string, camion_id string, ruta_id string, fecha_salida timestamp, "
        "fecha_llegada timestamp, carga_t double, tarifa_pen double",
    )
    rutas = spark.createDataFrame(
        [("R001", "Lima", "Ica", 300.0)], "ruta_id string, origen string, destino string, km double"
    )
    gastos = spark.createDataFrame(
        [("G1", "V1", "peaje", 100.0, date(2026, 3, 1)), ("G2", "V1", "viaticos", 50.0, date(2026, 3, 1))],
        "gasto_id string, viaje_id string, tipo string, monto_pen double, fecha date",
    )
    combustible = spark.createDataFrame(
        [("F1", "C001", date(2026, 3, 10), 100.0, 18.0)],
        "carga_id string, camion_id string, fecha date, galones double, precio_galon_pen double",
    )
    return viajes, rutas, gastos, combustible


def test_margen_resta_gastos_del_viaje(silver):
    viajes, rutas, gastos, _ = silver
    rows = {r["viaje_id"]: r for r in margen_por_viaje(viajes, rutas, gastos).collect()}
    assert rows["V1"]["margen_pen"] == 4850.0
    assert rows["V2"]["margen_pen"] == 4000.0  # sin gastos, margen = tarifa


def test_costo_por_km_reparte_combustible_por_km(silver):
    viajes, rutas, gastos, combustible = silver
    margen = margen_por_viaje(viajes, rutas, gastos)
    row = costo_por_km_ruta(margen, combustible).collect()[0]
    # 2 viajes x 300 km = 600 km; gastos 150 + combustible 100 x 18 = 1800 -> 1950 / 600
    assert row["viajes"] == 2
    assert row["costo_por_km_pen"] == pytest.approx(3.25)


def test_rendimiento_calcula_km_por_galon(silver):
    viajes, rutas, gastos, combustible = silver
    margen = margen_por_viaje(viajes, rutas, gastos)
    row = rendimiento_camion(margen, combustible).collect()[0]
    assert row["km_por_galon"] == pytest.approx(6.0)
    assert row["alerta_caida"] is False


def test_gasto_por_tipo_suma_por_mes(spark, silver):
    _, _, gastos, _ = silver
    expected = spark.createDataFrame(
        [("peaje", 2026, 3, 100.0, 1), ("viaticos", 2026, 3, 50.0, 1)],
        "tipo string, anio int, mes int, monto_pen double, registros long",
    )
    assert_df_equality(gasto_por_tipo(gastos), expected, ignore_row_order=True, ignore_nullable=True)
