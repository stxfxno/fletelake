# FleteLake en AWS: S3 + Glue (jobs y catálogo) + Athena + alerta de presupuesto.
# Pensado para el plan gratuito: pocos recursos, nada encendido 24/7.
#   terraform init && terraform apply
#   ... correr jobs ...
#   terraform destroy

terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    archive = {
      source  = "hashicorp/archive"
      version = "~> 2.4"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { Project = "fletelake", ManagedBy = "terraform" }
  }
}

data "aws_caller_identity" "current" {}

locals {
  bucket   = "fletelake-${data.aws_caller_identity.current.account_id}"
  data_uri = "s3://${local.bucket}"
  jobs = {
    bronze_to_silver = "bronze_to_silver.py"
    silver_to_gold   = "silver_to_gold.py"
  }
}

# ---------- Almacenamiento ----------

resource "aws_s3_bucket" "lake" {
  bucket        = local.bucket
  force_destroy = true # permite terraform destroy aunque haya datos
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    id     = "borrar-resultados-athena"
    status = "Enabled"
    filter { prefix = "athena-results/" }
    expiration { days = 7 }
  }
}

# ---------- Código de los jobs ----------

# El zip lleva la carpeta jobs/ adentro para que funcione "from jobs.common import ..."
data "archive_file" "jobs" {
  type        = "zip"
  output_path = "${path.module}/build/jobs.zip"

  dynamic "source" {
    for_each = fileset("${path.module}/../../jobs", "**/*.py")
    content {
      content  = file("${path.module}/../../jobs/${source.value}")
      filename = "jobs/${source.value}"
    }
  }
}

resource "aws_s3_object" "jobs_zip" {
  bucket = aws_s3_bucket.lake.id
  key    = "scripts/jobs.zip"
  source = data.archive_file.jobs.output_path
  etag   = data.archive_file.jobs.output_md5
}

resource "aws_s3_object" "entry" {
  for_each = local.jobs
  bucket   = aws_s3_bucket.lake.id
  key      = "scripts/${each.value}"
  source   = "${path.module}/../../jobs/${each.value}"
  etag     = filemd5("${path.module}/../../jobs/${each.value}")
}

# ---------- IAM para Glue ----------

resource "aws_iam_role" "glue" {
  name = "fletelake-glue"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3" {
  name = "fletelake-s3"
  role = aws_iam_role.glue.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
      Resource = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
    }]
  })
}

# ---------- Glue: jobs, catálogo y crawler ----------

resource "aws_glue_job" "this" {
  for_each          = local.jobs
  name              = "fletelake-${replace(each.key, "_", "-")}"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0"
  worker_type       = "G.1X"
  number_of_workers = 2  # el mínimo: mantiene el costo en centavos
  timeout           = 10 # minutos
  max_retries       = 0

  command {
    name            = "glueetl"
    script_location = "s3://${local.bucket}/${aws_s3_object.entry[each.key].key}"
    python_version  = "3"
  }

  default_arguments = {
    "--DATA_ROOT"                        = local.data_uri
    "--extra-py-files"                   = "s3://${local.bucket}/${aws_s3_object.jobs_zip.key}"
    "--enable-continuous-cloudwatch-log" = "true"
    "--job-language"                     = "python"
  }

  execution_property {
    max_concurrent_runs = 1
  }
}

resource "aws_glue_catalog_database" "gold" {
  name = "fletelake_gold"
}

resource "aws_glue_crawler" "gold" {
  name          = "fletelake-gold"
  role          = aws_iam_role.glue.arn
  database_name = aws_glue_catalog_database.gold.name

  dynamic "s3_target" {
    for_each = ["margen_viaje", "costo_km_ruta", "rendimiento_camion", "gasto_tipo", "calidad"]
    content {
      path = "s3://${local.bucket}/gold/${s3_target.value}/"
    }
  }
  # Sin schedule: solo corre cuando lo lanzas a mano
}

# ---------- Athena ----------

resource "aws_athena_workgroup" "this" {
  name          = "fletelake"
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    bytes_scanned_cutoff_per_query  = 1073741824 # 1 GB por consulta como máximo
    result_configuration {
      output_location = "s3://${local.bucket}/athena-results/"
    }
  }
}

# ---------- Alerta de presupuesto ----------

resource "aws_budgets_budget" "monthly" {
  count = var.alert_email == "" ? 0 : 1 # sin correo no se crea la alerta

  name         = "fletelake-mensual"
  budget_type  = "COST"
  limit_amount = var.budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}
