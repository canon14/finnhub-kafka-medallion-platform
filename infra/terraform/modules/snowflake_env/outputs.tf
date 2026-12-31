output "database_name" {
  value = snowflake_database.warehouse.name
}

output "schema_names" {
  value = [for s in snowflake_schema.medallion : s.name]
}

output "warehouse_name" {
  value = snowflake_warehouse.compute.name
}

output "app_role_name" {
  value = snowflake_account_role.app.name
}

output "flyway_role_name" {
  value = snowflake_account_role.flyway.name
}
