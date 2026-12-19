# Copyright 2024 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Token for the Apigee provider, generated with gcloud auth print-access-token.
variable "access_token" {
  type = string
}

# Whether to deploy API proxies. Should be false only if PSC backend hosts
# are not yet known.
variable "include_proxies" {
  type = bool
}

# Project that hosts the Apigee organization and associated load balancer.
variable "project_id" {
  type = string
}

# Name of the backend service associated with the load balancer created during
# Apigee one-click provisioning.
variable "apigee_backend_service_name" {
  type = string
}

# Name of the URL map associated with the load balancer created during Apigee
# one-click provisioning.
variable "apigee_lb_url_map_name" {
  type = string
}

# Name of the target HTTP proxy associated with the load balancer created during
# Apigee one-click provisioning.
variable "apigee_http_proxy_name" {
  type = string
}

# Name of the Apigee PSC network endpoint group attached to the backend service.
variable "apigee_neg_name" {
  type = string
}

# Hostname for the Mixer API once it is proxied by Apigee.
variable "api_hostname" {
  type = string
}

# Hostname for the public-facing version of the NL API.
variable "nl_api_hostname" {
  type = string
}

# ID of the GCP project that publishes a PSC service for the public-facing
# version of the NL API.
variable "nl_psc_project" {
  type = string
}

# Name of the PSC service for the public-facing version of the NL API.
variable "nl_psc_service_name" {
  type = string
}

# Service Account email to use for the Apigee proxy deployment (Cloud Run invoker).
variable "deployment_service_account" {
  type = string
}

# Maximum requests per IP allowed within 60 seconds by Cloud Armor (DDoS backstop).
variable "cloud_armor_rate_limit_count" {
  type    = number
  default = 10000
}

# Whether the Cloud Armor per-IP rate limit throttle rule runs in preview (log-only) mode.
variable "cloud_armor_rate_limit_preview" {
  type    = bool
  default = true
}

# Whether the Cloud Armor OWASP CRS WAF rules run in preview (log-only) mode.
variable "cloud_armor_waf_preview" {
  type    = bool
  default = true
}

variable "activate_static_nat" {
  description = "Set false to reserve the Apigee NAT IP without activating; flip to true after Mixer Cloud Armor allowlist is attached."
  type        = bool
  default     = false
}
