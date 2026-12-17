"""Sesión de Spark y rutas. El mismo código corre en local, contra MinIO o en AWS Glue."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession


def _glue_arg(name: str) -> str | None:
    """Glue pasa los parámetros como --NOMBRE valor en sys.argv, no como variables de entorno."""
    flag = f"--{name}"
    if flag in sys.argv:
        i = sys.argv.index(flag)
        if i + 1 < len(sys.argv):
            return sys.argv[i + 1]
    return None


def data_root() -> str:
    """Raíz del data lake: carpeta local, s3a://bucket (MinIO) o s3://bucket (Glue)."""
    return (_glue_arg("DATA_ROOT") or os.getenv("DATA_ROOT", "data")).rstrip("/")


def layer_path(layer: str, table: str) -> str:
    return f"{data_root()}/{layer}/{table}"


def get_spark(app_name: str = "fletelake") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "America/Lima")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "8"))
    )
    if not (os.getenv("GLUE_JOB") or _glue_arg("DATA_ROOT")):
        builder = builder.master(os.getenv("SPARK_MASTER", "local[*]")).config(
            "spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g")
        )
    endpoint = os.getenv("S3_ENDPOINT")  # p. ej. http://minio:9000
    if endpoint:
        builder = (
            builder.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4")
            .config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
            .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", ""))
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return builder.getOrCreate()
