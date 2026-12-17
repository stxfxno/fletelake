"""Falla el pipeline si alguna tabla supera el umbral de cuarentena.

El umbral es alto (20%) porque los errores se propagan: si se descarta un camión,
también se descartan sus viajes, gastos y cargas de combustible.
"""

from __future__ import annotations

import os
import sys

import duckdb

from jobs.common.spark import layer_path

UMBRAL = float(os.getenv("UMBRAL_CUARENTENA", "20"))


def main() -> int:
    path = layer_path("gold", "calidad") + "/*.parquet"
    rows = duckdb.sql(
        f"select tabla, max(pct_cuarentena) pct from read_parquet('{path}') group by tabla order by tabla"
    ).fetchall()
    fallas = [(t, p) for t, p in rows if p > UMBRAL]
    for tabla, pct in rows:
        estado = "FALLA" if pct > UMBRAL else "ok"
        print(f"{tabla:12s} {pct:5.1f}% en cuarentena  {estado}")
    return 1 if fallas else 0


if __name__ == "__main__":
    sys.exit(main())
