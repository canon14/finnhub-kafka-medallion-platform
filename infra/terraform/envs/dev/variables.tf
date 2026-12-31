variable "snowflake_role" {
  description = "Snowflake role Terraform assumes. Use ACCOUNTADMIN for initial dev provisioning only."
  type        = string
  default     = "ACCOUNTADMIN"
}

variable "database_name" {
  type    = string
  default = "FINNHUB_DW"
}

variable "warehouse_name" {
  type    = string
  default = "FINNHUB_XSMALL_WH"
}

variable "app_role_name" {
  type    = string
  default = "FINNHUB_RW_ROLE"
}

variable "flyway_role_name" {
  type    = string
  default = "FINNHUB_FLYWAY_ROLE"
}

variable "grant_app_role_to_users" {
  description = "Existing users that should receive FINNHUB_RW_ROLE."
  type        = set(string)
  default     = ["TERRAFORM_SVC"]
}

variable "grant_flyway_role_to_users" {
  description = "Existing users that should receive FINNHUB_FLYWAY_ROLE."
  type        = set(string)
  default     = ["TERRAFORM_SVC"]
}
