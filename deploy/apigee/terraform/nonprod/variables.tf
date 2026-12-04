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

# Hostname for the Mixer API once it is proxied by Apigee.
variable "api_hostname" {
  type = string
}

# Hostname that permanently points to Mixer API's Cloud Endpoints deployment.
variable "api_esp_hostname" {
  type = string
}

# Service Account email to use for the Apigee proxy deployment (Cloud Run invoker).
variable "deployment_service_account" {
  type = string
}

# Hostname for the staging datcom-auth OAuth service routed through this LB.
variable "auth_hostname" {
  type = string
}

# Cross-project backend service ID for staging datcom-auth (request logging on).
variable "auth_backend_service_id" {
  type = string
}

# Cross-project backend service ID for staging datcom-auth /oauth/callback (request logging off).
variable "auth_callback_backend_service_id" {
  type = string
}
