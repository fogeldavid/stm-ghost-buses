variable "region" {
  description = "AWS region. New-style AWS projects only allow the region they were created in."
  type        = string
  default     = "us-east-2"
}

variable "alert_email" {
  description = "Address that gets an email when collection fails."
  type        = string
}

variable "stm_key_parameter" {
  description = "Name of the SSM parameter holding the STM key. Created by hand, because Terraform would write the key into its state file."
  type        = string
  default     = "/stm-ghost-buses/stm-api-key"
}

variable "collector_schedule" {
  description = "How often to save the live feeds. Each run makes 2 STM requests."
  type        = string
  default     = "rate(1 minute)"
}

variable "databricks_host" {
  description = "Address of the Databricks workspace, such as https://dbc-example.cloud.databricks.com."
  type        = string
}

variable "databricks_volume" {
  description = "Databricks volume that receives the files."
  type        = string
  default     = "/Volumes/workspace/stm/data"
}

variable "databricks_login_parameter" {
  description = "Name of the SSM parameter holding the robot account's client_id and client_secret as JSON. Created by hand, like the STM key."
  type        = string
  default     = "/stm-ghost-buses/databricks-login"
}

variable "databricks_job" {
  description = "Name of the Databricks job that runs the pipeline, as set in databricks.yml."
  type        = string
  default     = "stm-ghost-buses"
}
