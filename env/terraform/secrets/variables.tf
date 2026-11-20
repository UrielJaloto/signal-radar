variable "environment_directory" {
  description = "Directory, relative to this module, that receives secrets/ and .env."
  type        = string
  default     = "../.."
}

variable "authority_validity_hours" {
  description = "Lifetime of the local certificate authority."
  type        = number
  default     = 8760
}

variable "certificate_validity_hours" {
  description = "Lifetime of every server and client certificate."
  type        = number
  default     = 2160
}

variable "password_length" {
  description = "Length of every generated password."
  type        = number
  default     = 32
}

variable "key_bytes" {
  description = "Size in bytes of every generated symmetric key."
  type        = number
  default     = 32
}
