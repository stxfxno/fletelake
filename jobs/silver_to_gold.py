"""Silver -> Gold: KPIs de costo, rendimiento y margen.

Uso local:  python -m jobs.silver_to_gold
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from jobs.common.spark import get_spark, layer_path

CAIDA_RENDIMIENTO = 0.15  # alerta si el km/galón cae más de 15% frente al promedio del camión


def margen_por_viaje(viajes: DataFrame, rutas: DataFrame, gastos: DataFrame) -> DataFrame:
    """Margen = tarifa - gastos del viaje - combustible estimado del tramo."""
    gastos_viaje = gastos.groupBy("viaje_id").agg(F.sum("monto_pen").alias("gastos_pen"))
    return (
        viajes.join(rutas.select("ruta_id", "origen", "destino", "km"), "ruta_id")
        .join(gastos_viaje, "viaje_id", "left")
        .fillna({"gastos_pen": 0.0})
        .withColumn("anio", F.year("fecha_salida"))
        .withColumn("mes", F.month("fecha_salida"))
        .withColumn("margen_pen", F.round(F.col("tarifa_pen") - F.col("gastos_pen"), 2))
        .select(
            "viaje_id",
            "camion_id",
            "ruta_id",
            "origen",
            "destino",
            "km",
            "tarifa_pen",
            "gastos_pen",
            "margen_pen",
            "anio",
            "mes",
        )
    )


def costo_por_km_ruta(margen: DataFrame, combustible: DataFrame) -> DataFrame:
    """Costo por km por ruta y mes. El combustible del mes de cada camión se reparte por km recorrido."""
    comb_mes = (
        combustible.withColumn("anio", F.year("fecha"))
        .withColumn("mes", F.month("fecha"))
        .groupBy("camion_id", "anio", "mes")
        .agg(F.sum(F.col("galones") * F.col("precio_galon_pen")).alias("combustible_pen"))
    )
    km_camion_mes = margen.groupBy("camion_id", "anio", "mes").agg(F.sum("km").alias("km_camion_mes"))
    viaje_comb = (
        margen.join(comb_mes, ["camion_id", "anio", "mes"], "left")
        .join(km_camion_mes, ["camion_id", "anio", "mes"])
        .withColumn(
            "combustible_viaje_pen",
            F.coalesce(F.col("combustible_pen") * F.col("km") / F.col("km_camion_mes"), F.lit(0.0)),
        )
    )
    return (
        viaje_comb.groupBy("ruta_id", "origen", "destino", "anio", "mes")
        .agg(
            F.count("*").alias("viajes"),
            F.sum("km").alias("km_total"),
            F.sum("gastos_pen").alias("gastos_pen"),
            F.sum("combustible_viaje_pen").alias("combustible_pen"),
        )
        .withColumn(
            "costo_por_km_pen",
            F.round((F.col("gastos_pen") + F.col("combustible_pen")) / F.col("km_total"), 3),
        )
    )


def rendimiento_camion(margen: DataFrame, combustible: DataFrame) -> DataFrame:
    """km por galón por camión y mes, con alerta si cae más de 15% frente a su promedio."""
    km = margen.groupBy("camion_id", "anio", "mes").agg(F.sum("km").alias("km"))
    gal = (
        combustible.withColumn("anio", F.year("fecha"))
        .withColumn("mes", F.month("fecha"))
        .groupBy("camion_id", "anio", "mes")
        .agg(F.sum("galones").alias("galones"))
    )
    w = Window.partitionBy("camion_id")
    return (
        km.join(gal, ["camion_id", "anio", "mes"])
        .filter(F.col("galones") > 0)
        .withColumn("km_por_galon", F.round(F.col("km") / F.col("galones"), 3))
        .withColumn("promedio_camion", F.round(F.avg("km_por_galon").over(w), 3))
        .withColumn(
            "alerta_caida",
            F.col("km_por_galon") < F.col("promedio_camion") * (1 - CAIDA_RENDIMIENTO),
        )
    )


def gasto_por_tipo(gastos: DataFrame) -> DataFrame:
    return (
        gastos.withColumn("anio", F.year("fecha"))
        .withColumn("mes", F.month("fecha"))
        .groupBy("tipo", "anio", "mes")
        .agg(F.round(F.sum("monto_pen"), 2).alias("monto_pen"), F.count("*").alias("registros"))
    )


def calidad(spark: SparkSession) -> DataFrame:
    rows = []
    for table in ["camiones", "rutas", "viajes", "gastos", "combustible"]:
        ok = spark.read.parquet(layer_path("silver", table)).count()
        q = spark.read.parquet(layer_path("quarantine", table))
        bad = q.count()
        por_regla = {r["regla_fallida"]: r["count"] for r in q.groupBy("regla_fallida").count().collect()}
        for regla, n in (por_regla or {"-": 0}).items():
            rows.append((table, regla, n, ok, bad, round(100 * bad / (ok + bad), 2) if ok + bad else 0.0))
    return spark.createDataFrame(
        rows, "tabla string, regla string, filas_regla long, validas long, cuarentena long, pct_cuarentena double"
    )


def run(spark: SparkSession) -> None:
    viajes = spark.read.parquet(layer_path("silver", "viajes"))
    rutas = spark.read.parquet(layer_path("silver", "rutas"))
    gastos = spark.read.parquet(layer_path("silver", "gastos"))
    combustible = spark.read.parquet(layer_path("silver", "combustible"))

    margen = margen_por_viaje(viajes, rutas, gastos).cache()
    outputs = {
        "margen_viaje": margen,
        "costo_km_ruta": costo_por_km_ruta(margen, combustible),
        "rendimiento_camion": rendimiento_camion(margen, combustible),
        "gasto_tipo": gasto_por_tipo(gastos),
    }
    for name, df in outputs.items():
        df.write.mode("overwrite").partitionBy("anio", "mes").parquet(layer_path("gold", name))
        print(f"gold/{name} escrito")
    calidad(spark).coalesce(1).write.mode("overwrite").parquet(layer_path("gold", "calidad"))
    print("gold/calidad escrito")


if __name__ == "__main__":
    t0 = time.time()
    spark = get_spark("silver_to_gold")
    run(spark)
    print(f"Silver -> Gold en {time.time() - t0:.1f} s")
    spark.stop()
