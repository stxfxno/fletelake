variable "region" {
  description = "Región de AWS"
  type        = string
  default     = "us-east-1"
}

variable "budget_usd" {
  description = "Presupuesto mensual en USD para la alerta"
  type        = string
  default     = "5"
}

variable "alert_email" {
  description = "Correo que recibe la alerta de presupuesto (vacío = sin alerta)"
  type        = string
  default     = ""
}
