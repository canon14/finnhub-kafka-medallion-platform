output "snowflake_database" {
  value = module.snowflake_env.database_name
}

output "snowflake_schemas" {
  value = module.snowflake_env.schema_names
}

output "snowflake_warehouse" {
  value = module.snowflake_env.warehouse_name
}

output "snowflake_app_role" {
  value = module.snowflake_env.app_role_name
}

output "snowflake_flyway_role" {
  value = module.snowflake_env.flyway_role_name
}
