# FleteLake

Pipeline de datos para una empresa de transporte de carga: consolida viajes, gastos y combustible, limpia los datos con reglas de calidad y calcula el costo por km, el rendimiento de cada camión y el margen por viaje.

**Stack:** Python · PySpark · AWS (S3, Glue, Glue Data Catalog, Athena, Budgets) · Terraform · Airflow · DuckDB · Streamlit · pytest + chispa · GitHub Actions · Docker

## Arquitectura

```
Generador Python ──► Bronze ──► Silver ──► Gold ──► Athena / DuckDB ──► Dashboard
(CSV + JSONL)        (crudo)    (PySpark:   (PySpark:
                                 tipos,      KPIs por ruta,
                                 dedup,      camión y mes)
                                 cuarentena)
```

| Capa | Local (gratis) | AWS |
| --- | --- | --- |
| Almacenamiento | Carpeta `data/` o MinIO | S3 |
| Procesamiento | PySpark en Docker | AWS Glue 5.0 (Spark 3.5) |
| SQL | DuckDB | Glue Data Catalog + Athena |
| Orquestación | Airflow | Corrida manual de los jobs |
| Infraestructura | docker-compose | Terraform |

El mismo código corre en los dos entornos: los jobs leen la raíz del data lake de `DATA_ROOT` (carpeta local, `s3a://` para MinIO o `s3://` en Glue).

## Cómo correrlo

Solo necesitas Docker Desktop.

```bash
docker compose build
docker compose run --rm app python -m generator.generate_data --scale 0.2
docker compose run --rm app python -m jobs.bronze_to_silver
docker compose run --rm app python -m jobs.silver_to_gold
docker compose run --rm app python -m jobs.check_quality
docker compose up dashboard          # http://localhost:8501
```

Tests: `docker compose run --rm app python -m pytest -q`
Airflow: `docker compose up airflow` → http://localhost:8080 (la clave del usuario `admin` aparece en el log al arrancar).

Con `--scale 1.0` se generan ~1M de filas; en laptops con poca RAM usa 0.2.

## Datos y reglas de calidad

| Tabla | Filas (scale 0.2) | Reglas |
| --- | --- | --- |
| camiones | 50 | Placa única |
| rutas | 40 | Km mayor a 0 |
| viajes | ~30,000 | Fechas válidas, llegada después de salida, camión y ruta existen, tarifa positiva, sin duplicados |
| gastos | ~100,000 | Fecha válida, monto positivo, viaje existe |
| combustible | ~55,000 | Fecha válida, galones positivos, precio entre S/10 y S/30, camión existe |

El combustible se deriva de los km reales de cada camión (rendimiento de 5.5 a 8 km/galón con ruido), y 3 camiones tienen un mes con caída de 25% para probar las alertas. Las filas que rompen una regla van a `data/quarantine/<tabla>` con el nombre de la regla.

## KPIs (capa Gold)

- `costo_km_ruta`: costo por km por ruta y mes (gastos + combustible repartido por km).
- `rendimiento_camion`: km por galón por camión y mes, con alerta si cae más de 15% frente a su promedio.
- `margen_viaje`: tarifa menos gastos de cada viaje.
- `gasto_tipo`: gasto mensual por tipo.
- `calidad`: % de filas en cuarentena por tabla y regla.

## Métricas (corrida local, scale 0.2, 2 núcleos)

| Métrica | Valor |
| --- | --- |
| Filas en Bronze | 185,866 |
| Bronze → Silver | 55 s |
| Silver → Gold | 41 s |
| Cuarentena | 5% (rutas) a 16% (gastos) |
| Alertas de rendimiento | 5 de 552 meses-camión |
| Tests | 9, todos en verde |
| Docker | Imagen construida y los 9 tests en verde dentro del contenedor; pipeline y dashboard probados |

### Corrida en AWS (us-east-2, 16 dic 2026, 93,422 filas)

| Paso | Resultado |
| --- | --- |
| Glue `bronze-to-silver` | SUCCEEDED en 124 s (248 DPU-s) |
| Glue `silver-to-gold` | SUCCEEDED en 163 s (326 DPU-s) |
| Crawler | 5 tablas en `fletelake_gold` |
| Athena (rutas más caras por km) | 17.9 KB escaneados en 0.8 s |
| Costo total | ~US$0.07 en créditos del plan gratuito (574 DPU-s de Glue) |

La cuarentena de gastos es alta porque los errores se propagan: si se descarta un camión por placa duplicada, también se descartan sus viajes y los gastos de esos viajes.

## Despliegue en AWS (plan gratuito)

```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # pon tu correo
terraform init
terraform apply
# sigue los comandos que imprime el output "comandos"
terraform destroy                              # al terminar
```

Reglas de costo: 2 workers por job de Glue, timeout de 10 minutos, límite de 1 GB por consulta en Athena, alerta de presupuesto en US$5 y nada encendido 24/7.

## Decisiones técnicas

- **Bronze todo en texto:** los tipos se aplican en Silver, así un dato mal formado no rompe la lectura y termina en cuarentena con su regla.
- **Cuarentena en vez de descartar:** cada fila rechazada guarda la regla que rompió, para medir y explicar la calidad.
- **Parquet particionado por año y mes:** Athena escanea menos datos y cuesta menos.
- **Funciones puras de transformación:** cada regla y cada KPI se prueba con DataFrames pequeños, sin leer archivos.
