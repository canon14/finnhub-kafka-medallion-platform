variable "database_name" {
  description = "Medallion warehouse database."
  type        = string
  default     = "FINNHUB_DW"
}

variable "schema_names" {
  description = "Medallion schemas created in the warehouse database."
  type        = set(string)
  default     = ["BRONZE", "SILVER", "GOLD", "SEMANTIC"]
}

variable "warehouse_name" {
  description = "Compute warehouse used by loads and transforms."
  type        = string
  default     = "FINNHUB_XSMALL_WH"
}

variable "warehouse_auto_suspend_seconds" {
  description = "Seconds of inactivity before the warehouse suspends."
  type        = number
  default     = 60
}

variable "app_role_name" {
  description = "Least-privilege role for Airflow and pipeline jobs."
  type        = string
  default     = "FINNHUB_RW_ROLE"
}

variable "grant_app_role_to_users" {
  description = "Existing Snowflake users that receive the app role (Snowsight login, Terraform user)."
  type        = set(string)
  default     = []
}

variable "comment" {
  description = "Comment applied to created Snowflake infrastructure."
  type        = string
  default     = "Finnhub medallion dev (Terraform)"
}
