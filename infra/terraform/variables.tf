variable "subscription_id" {
  description = "Azure subscription ID"
  type        = string
}

variable "location" {
  description = "Azure region, ideally the same as the Databricks workspace"
  type        = string
  default     = "germanywestcentral"
}

variable "resource_group_name" {
  type    = string
  default = "rg-o2c-lakehouse"
}

variable "storage_account_name" {
  description = "Globally unique, 3-24 lowercase letters and digits"
  type        = string
}

variable "tags" {
  type = map(string)
  default = {
    project = "sap-o2c-lakehouse"
    env     = "dev"
  }
}
