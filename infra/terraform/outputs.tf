output "storage_account_name" {
  value = azurerm_storage_account.lake.name
}

output "access_connector_id" {
  description = "Paste this into Catalog Explorer > External data > Credentials > Create credential"
  value       = azurerm_databricks_access_connector.uc.id
}
