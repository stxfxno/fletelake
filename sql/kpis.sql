-- Consultas de los KPIs. Funcionan en Athena tal cual (tablas creadas por el crawler en la base fletelake_gold).
-- En DuckDB local, reemplaza cada tabla por read_parquet('data/gold/<tabla>/*/*/*.parquet', hive_partitioning=1).

-- 1. Rutas más caras por km en el año
SELECT origen, destino, SUM(viajes) AS viajes,
       ROUND(SUM(gastos_pen + combustible_pen) / SUM(km_total), 3) AS costo_por_km_pen
FROM costo_km_ruta
GROUP BY origen, destino
ORDER BY costo_por_km_pen DESC
LIMIT 10;

-- 2. Rutas más y menos rentables (margen promedio por viaje)
SELECT origen, destino, COUNT(*) AS viajes, ROUND(AVG(margen_pen), 2) AS margen_promedio_pen
FROM margen_viaje
GROUP BY origen, destino
ORDER BY margen_promedio_pen DESC;

-- 3. Camiones con caída de rendimiento
SELECT camion_id, anio, mes, km_por_galon, promedio_camion
FROM rendimiento_camion
WHERE alerta_caida
ORDER BY anio, mes;

-- 4. Gasto mensual por tipo
SELECT anio, mes, tipo, monto_pen
FROM gasto_tipo
ORDER BY anio, mes, monto_pen DESC;
