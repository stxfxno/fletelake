"""Dashboard de FleteLake. Lee la capa Gold con DuckDB.

Uso: streamlit run dashboard/app.py
"""

from __future__ import annotations

import os

import duckdb
import streamlit as st

ROOT = os.getenv("DATA_ROOT", "data").rstrip("/")


def gold(table: str) -> str:
    return f"read_parquet('{ROOT}/gold/{table}/*/*/*.parquet', hive_partitioning=1)"


@st.cache_data
def q(sql: str):
    return duckdb.sql(sql).df()


st.set_page_config(page_title="FleteLake", layout="wide")
st.title("FleteLake: costos de transporte de carga")

kpi = q(f"""
    select count(*) viajes, round(sum(tarifa_pen)) ingresos, round(avg(margen_pen), 2) margen
    from {gold("margen_viaje")}
""").iloc[0]
c1, c2, c3 = st.columns(3)
c1.metric("Viajes válidos", f"{int(kpi.viajes):,}")
c2.metric("Ingresos (S/)", f"{kpi.ingresos:,.0f}")
c3.metric("Margen promedio por viaje (S/)", f"{kpi.margen:,.2f}")

st.subheader("Costo por km por mes (S/)")
mensual = q(f"""
    select make_date(anio, mes, 1) mes,
           round(sum(gastos_pen + combustible_pen) / sum(km_total), 3) costo_por_km
    from {gold("costo_km_ruta")} group by all order by mes
""")
st.line_chart(mensual, x="mes", y="costo_por_km")

col_a, col_b = st.columns(2)
with col_a:
    st.subheader("Rutas más caras por km")
    st.dataframe(
        q(f"""
        select origen || ' - ' || destino ruta, sum(viajes) viajes,
               round(sum(gastos_pen + combustible_pen) / sum(km_total), 3) "S/ por km"
        from {gold("costo_km_ruta")} group by all order by 3 desc limit 10
    """),
        hide_index=True,
    )
with col_b:
    st.subheader("Alertas de rendimiento")
    st.dataframe(
        q(f"""
        select camion_id camion, anio, mes, km_por_galon "km/galón", promedio_camion promedio
        from {gold("rendimiento_camion")} where alerta_caida order by anio, mes
    """),
        hide_index=True,
    )

st.subheader("Calidad de datos")
st.dataframe(
    q(f"""
    select tabla, regla, filas_regla filas, pct_cuarentena "% cuarentena tabla"
    from read_parquet('{ROOT}/gold/calidad/*.parquet') order by tabla, filas desc
"""),
    hide_index=True,
)
