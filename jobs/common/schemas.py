"""Esquemas explícitos de la capa Bronze. Todo entra como texto y se tipa en Silver."""

from pyspark.sql.types import StringType, StructField, StructType


def _all_strings(*cols: str) -> StructType:
    return StructType([StructField(c, StringType(), True) for c in cols])


BRONZE_SCHEMAS = {
    "camiones": _all_strings("camion_id", "placa", "marca", "capacidad_t", "anio"),
    "rutas": _all_strings("ruta_id", "origen", "destino", "km"),
    "viajes": _all_strings(
        "viaje_id", "camion_id", "ruta_id", "fecha_salida", "fecha_llegada", "carga_t", "tarifa_pen"
    ),
    "gastos": _all_strings("gasto_id", "viaje_id", "tipo", "monto_pen", "fecha"),
    "combustible": _all_strings("carga_id", "camion_id", "fecha", "galones", "precio_galon_pen"),
}

FORMATS = {"combustible": "json"}  # el resto llega en CSV
