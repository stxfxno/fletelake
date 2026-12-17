"""Reglas de calidad. Cada regla es una expresión booleana: True = la fila es válida.

Las filas que fallan van a cuarentena con el nombre de la primera regla que rompen.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def apply_rules(df: DataFrame, rules: dict[str, Column]) -> tuple[DataFrame, DataFrame]:
    """Devuelve (válidas, cuarentena). La cuarentena agrega la columna regla_fallida."""
    failed = F.lit(None).cast("string")
    for name, cond in reversed(list(rules.items())):
        failed = F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)).otherwise(failed)
    tagged = df.withColumn("regla_fallida", failed)
    valid = tagged.filter(F.col("regla_fallida").isNull()).drop("regla_fallida")
    quarantine = tagged.filter(F.col("regla_fallida").isNotNull()).withColumn("detectado_en", F.current_timestamp())
    return valid, quarantine
