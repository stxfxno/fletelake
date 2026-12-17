"""Bronze -> Silver: tipa, deduplica y separa filas inválidas en cuarentena.

Uso local:  python -m jobs.bronze_to_silver
En Glue:    el mismo archivo, con DATA_ROOT=s3://<bucket> y GLUE_JOB=1
"""

from __future__ import annotations

import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from jobs.common.quality import apply_rules
from jobs.common.schemas import BRONZE_SCHEMAS, FORMATS
from jobs.common.spark import get_spark, layer_path


def read_bronze(spark: SparkSession, table: str) -> DataFrame:
    reader = spark.read.schema(BRONZE_SCHEMAS[table])
    path = layer_path("bronze", table)
    if FORMATS.get(table) == "json":
        return reader.json(path)
    return reader.option("header", True).csv(path)


# ---------- Transformaciones puras (se prueban en tests/) ----------


def clean_camiones(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = df.select(
        F.trim("camion_id").alias("camion_id"),
        F.upper(F.trim("placa")).alias("placa"),
        F.trim("marca").alias("marca"),
        F.col("capacidad_t").cast("int").alias("capacidad_t"),
        F.col("anio").cast("int").alias("anio"),
    ).dropDuplicates(["camion_id"])
    # Una placa repetida en dos camiones es sospechosa: ambos van a cuarentena
    dup_placas = typed.groupBy("placa").count().filter("count > 1").select("placa")
    flagged = typed.join(dup_placas.withColumn("placa_dup", F.lit(True)), "placa", "left")
    valid, quarantine = apply_rules(flagged, {"placa_unica": F.col("placa_dup").isNull()})
    return valid.drop("placa_dup"), quarantine.drop("placa_dup")


def clean_rutas(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = df.select(
        F.trim("ruta_id").alias("ruta_id"),
        F.initcap(F.trim("origen")).alias("origen"),
        F.initcap(F.trim("destino")).alias("destino"),
        F.col("km").cast("double").alias("km"),
    ).dropDuplicates(["ruta_id"])
    return apply_rules(typed, {"km_valido": F.col("km") > 0})


def clean_viajes(df: DataFrame, camiones: DataFrame, rutas: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = df.select(
        F.trim("viaje_id").alias("viaje_id"),
        F.trim("camion_id").alias("camion_id"),
        F.trim("ruta_id").alias("ruta_id"),
        F.to_timestamp("fecha_salida").alias("fecha_salida"),
        F.to_timestamp("fecha_llegada").alias("fecha_llegada"),
        F.col("carga_t").cast("double").alias("carga_t"),
        F.col("tarifa_pen").cast("double").alias("tarifa_pen"),
    ).dropDuplicates()  # duplicados exactos
    typed = typed.dropDuplicates(["viaje_id"])
    with_refs = typed.join(camiones.select("camion_id", F.lit(True).alias("_cam")), "camion_id", "left").join(
        rutas.select("ruta_id", F.lit(True).alias("_ruta")), "ruta_id", "left"
    )
    valid, quarantine = apply_rules(
        with_refs,
        {
            "fechas_validas": F.col("fecha_salida").isNotNull() & F.col("fecha_llegada").isNotNull(),
            "llegada_despues_de_salida": F.col("fecha_llegada") > F.col("fecha_salida"),
            "camion_existe": F.col("_cam").isNotNull(),
            "ruta_existe": F.col("_ruta").isNotNull(),
            "tarifa_positiva": F.col("tarifa_pen") > 0,
        },
    )
    return valid.drop("_cam", "_ruta"), quarantine.drop("_cam", "_ruta")


def clean_gastos(df: DataFrame, viajes: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = df.select(
        F.trim("gasto_id").alias("gasto_id"),
        F.trim("viaje_id").alias("viaje_id"),
        F.lower(F.trim("tipo")).alias("tipo"),
        F.col("monto_pen").cast("double").alias("monto_pen"),
        F.to_date("fecha", "yyyy-MM-dd").alias("fecha"),
        F.col("fecha").alias("fecha_original"),
    ).dropDuplicates(["gasto_id"])
    with_ref = typed.join(viajes.select("viaje_id", F.lit(True).alias("_v")), "viaje_id", "left")
    valid, quarantine = apply_rules(
        with_ref,
        {
            "fecha_valida": F.col("fecha").isNotNull(),
            "monto_positivo": F.col("monto_pen") > 0,
            "viaje_existe": F.col("_v").isNotNull(),
        },
    )
    return valid.drop("_v", "fecha_original"), quarantine.drop("_v")


def clean_combustible(df: DataFrame, camiones: DataFrame) -> tuple[DataFrame, DataFrame]:
    typed = df.select(
        F.trim("carga_id").alias("carga_id"),
        F.trim("camion_id").alias("camion_id"),
        F.to_date("fecha", "yyyy-MM-dd").alias("fecha"),
        F.col("galones").cast("double").alias("galones"),
        F.col("precio_galon_pen").cast("double").alias("precio_galon_pen"),
    ).dropDuplicates(["carga_id"])
    with_ref = typed.join(camiones.select("camion_id", F.lit(True).alias("_c")), "camion_id", "left")
    valid, quarantine = apply_rules(
        with_ref,
        {
            "fecha_valida": F.col("fecha").isNotNull(),
            "galones_positivos": F.col("galones") > 0,
            "precio_razonable": F.col("precio_galon_pen").between(10, 30),
            "camion_existe": F.col("_c").isNotNull(),
        },
    )
    return valid.drop("_c"), quarantine.drop("_c")


# ---------- Orquestación del job ----------


def write(df: DataFrame, layer: str, table: str) -> int:
    df = df.cache()
    n = df.count()
    df.write.mode("overwrite").parquet(layer_path(layer, table))
    df.unpersist()
    return n


def run(spark: SparkSession) -> dict[str, dict[str, int]]:
    stats: dict[str, dict[str, int]] = {}

    def save(table: str, valid: DataFrame, quarantine: DataFrame) -> DataFrame:
        ok = write(valid, "silver", table)
        bad = write(quarantine, "quarantine", table)
        stats[table] = {"validas": ok, "cuarentena": bad}
        return spark.read.parquet(layer_path("silver", table))

    camiones = save("camiones", *clean_camiones(read_bronze(spark, "camiones")))
    rutas = save("rutas", *clean_rutas(read_bronze(spark, "rutas")))
    viajes = save("viajes", *clean_viajes(read_bronze(spark, "viajes"), camiones, rutas))
    save("gastos", *clean_gastos(read_bronze(spark, "gastos"), viajes))
    save("combustible", *clean_combustible(read_bronze(spark, "combustible"), camiones))
    return stats


if __name__ == "__main__":
    t0 = time.time()
    spark = get_spark("bronze_to_silver")
    result = run(spark)
    for table, s in result.items():
        total = s["validas"] + s["cuarentena"]
        pct = 100 * s["cuarentena"] / total if total else 0
        print(f"{table:12s} válidas={s['validas']:>9,}  cuarentena={s['cuarentena']:>7,} ({pct:.1f}%)")
    print(f"Bronze -> Silver en {time.time() - t0:.1f} s")
    spark.stop()
