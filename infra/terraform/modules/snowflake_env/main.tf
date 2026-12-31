resource "snowflake_database" "warehouse" {
  name    = var.database_name
  comment = var.comment
}

resource "snowflake_schema" "medallion" {
  for_each = var.schema_names

  database = snowflake_database.warehouse.name
  name     = each.value
  comment  = "${each.value} layer — ${var.comment}"
}

resource "snowflake_warehouse" "compute" {
  name           = var.warehouse_name
  warehouse_size = "XSMALL"
  warehouse_type = "STANDARD"

  auto_suspend        = var.warehouse_auto_suspend_seconds
  auto_resume         = "true"
  initially_suspended = true
  comment             = var.comment
}

resource "snowflake_account_role" "app" {
  name    = var.app_role_name
  comment = "Application / pipeline role for ${var.database_name}"
}

# --- Grants for FINNHUB_RW_ROLE ---
# Tables, views, dynamic tables, stages, and file formats are created later
# outside Terraform. Future grants let the app role use those objects after they exist.

resource "snowflake_grant_privileges_to_account_role" "app_warehouse" {
  account_role_name = snowflake_account_role.app.name
  privileges        = ["USAGE", "OPERATE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.compute.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_database" {
  account_role_name = snowflake_account_role.app.name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.warehouse.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_schemas" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges = [
    "USAGE",
    "CREATE TABLE",
    "CREATE DYNAMIC TABLE",
    "CREATE STAGE",
    "CREATE FILE FORMAT",
    "CREATE VIEW",
  ]
  on_schema {
    schema_name = each.value.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_future_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges        = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_future_dynamic_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges        = ["SELECT", "OPERATE", "MONITOR"]
  on_schema_object {
    future {
      object_type_plural = "DYNAMIC TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_future_views" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "VIEWS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_future_stages" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges        = ["READ", "WRITE"]
  on_schema_object {
    future {
      object_type_plural = "STAGES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "app_future_file_formats" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.app.name
  privileges        = ["USAGE"]
  on_schema_object {
    future {
      object_type_plural = "FILE FORMATS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_account_role" "app_to_sysadmin" {
  role_name        = snowflake_account_role.app.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_account_role" "app_to_users" {
  for_each = var.grant_app_role_to_users

  role_name = snowflake_account_role.app.name
  user_name = each.value
}

# --- Flyway / CI role ---
# ACCOUNTADMIN stays on Terraform only. Flyway and GitHub Actions use this role
# to create and replace warehouse objects, and to manage PR CI schemas.

resource "snowflake_account_role" "flyway" {
  name    = var.flyway_role_name
  comment = "Flyway and CI role for ${var.database_name}"
}

resource "snowflake_grant_privileges_to_account_role" "flyway_warehouse" {
  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["USAGE", "OPERATE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.compute.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_database" {
  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["USAGE", "CREATE SCHEMA"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.warehouse.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_schemas" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges = [
    "USAGE",
    "CREATE TABLE",
    "CREATE DYNAMIC TABLE",
    "CREATE STAGE",
    "CREATE FILE FORMAT",
    "CREATE VIEW",
  ]
  on_schema {
    schema_name = each.value.fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_all_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"]
  on_schema_object {
    all {
      object_type_plural = "TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_future_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"]
  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_all_dynamic_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT", "OPERATE", "MONITOR"]
  on_schema_object {
    all {
      object_type_plural = "DYNAMIC TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_future_dynamic_tables" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT", "OPERATE", "MONITOR"]
  on_schema_object {
    future {
      object_type_plural = "DYNAMIC TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_all_views" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT"]
  on_schema_object {
    all {
      object_type_plural = "VIEWS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_future_views" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = "VIEWS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_all_stages" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["READ", "WRITE"]
  on_schema_object {
    all {
      object_type_plural = "STAGES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_future_stages" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["READ", "WRITE"]
  on_schema_object {
    future {
      object_type_plural = "STAGES"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_all_file_formats" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["USAGE"]
  on_schema_object {
    all {
      object_type_plural = "FILE FORMATS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

resource "snowflake_grant_privileges_to_account_role" "flyway_future_file_formats" {
  for_each = snowflake_schema.medallion

  account_role_name = snowflake_account_role.flyway.name
  privileges        = ["USAGE"]
  on_schema_object {
    future {
      object_type_plural = "FILE FORMATS"
      in_schema          = each.value.fully_qualified_name
    }
  }
}

# CREATE OR REPLACE requires ownership of the existing object.
resource "snowflake_grant_ownership" "flyway_tables" {
  for_each = snowflake_schema.medallion

  account_role_name   = snowflake_account_role.flyway.name
  outbound_privileges = "COPY"
  on {
    all {
      object_type_plural = "TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }

  depends_on = [
    snowflake_grant_privileges_to_account_role.flyway_all_tables,
    snowflake_grant_privileges_to_account_role.app_future_tables,
  ]
}

resource "snowflake_grant_ownership" "flyway_views" {
  for_each = snowflake_schema.medallion

  account_role_name   = snowflake_account_role.flyway.name
  outbound_privileges = "COPY"
  on {
    all {
      object_type_plural = "VIEWS"
      in_schema          = each.value.fully_qualified_name
    }
  }

  depends_on = [
    snowflake_grant_privileges_to_account_role.flyway_all_views,
    snowflake_grant_privileges_to_account_role.app_future_views,
  ]
}

resource "snowflake_grant_ownership" "flyway_dynamic_tables" {
  for_each = snowflake_schema.medallion

  account_role_name   = snowflake_account_role.flyway.name
  outbound_privileges = "COPY"
  on {
    all {
      object_type_plural = "DYNAMIC TABLES"
      in_schema          = each.value.fully_qualified_name
    }
  }

  depends_on = [
    snowflake_grant_privileges_to_account_role.flyway_all_dynamic_tables,
    snowflake_grant_privileges_to_account_role.app_future_dynamic_tables,
  ]
}

resource "snowflake_grant_ownership" "flyway_stages" {
  for_each = snowflake_schema.medallion

  account_role_name   = snowflake_account_role.flyway.name
  outbound_privileges = "COPY"
  on {
    all {
      object_type_plural = "STAGES"
      in_schema          = each.value.fully_qualified_name
    }
  }

  depends_on = [
    snowflake_grant_privileges_to_account_role.flyway_all_stages,
    snowflake_grant_privileges_to_account_role.app_future_stages,
  ]
}

resource "snowflake_grant_ownership" "flyway_file_formats" {
  for_each = snowflake_schema.medallion

  account_role_name   = snowflake_account_role.flyway.name
  outbound_privileges = "COPY"
  on {
    all {
      object_type_plural = "FILE FORMATS"
      in_schema          = each.value.fully_qualified_name
    }
  }

  depends_on = [
    snowflake_grant_privileges_to_account_role.flyway_all_file_formats,
    snowflake_grant_privileges_to_account_role.app_future_file_formats,
  ]
}

resource "snowflake_grant_account_role" "flyway_to_sysadmin" {
  role_name        = snowflake_account_role.flyway.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_account_role" "flyway_to_users" {
  for_each = var.grant_flyway_role_to_users

  role_name = snowflake_account_role.flyway.name
  user_name = each.value
}
