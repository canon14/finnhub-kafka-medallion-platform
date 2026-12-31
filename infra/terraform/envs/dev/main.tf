module "snowflake_env" {
  source = "../../modules/snowflake_env"

  database_name              = var.database_name
  warehouse_name             = var.warehouse_name
  app_role_name              = var.app_role_name
  flyway_role_name           = var.flyway_role_name
  grant_app_role_to_users    = var.grant_app_role_to_users
  grant_flyway_role_to_users = var.grant_flyway_role_to_users
}
