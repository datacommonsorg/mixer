# Copyright 2026 Google LLC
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

variable "name" {
  description = "Name of the Cloud Armor security policy."
  type        = string
  default     = "apigee-cloud-armor-policy"
}

variable "description" {
  description = "Description of the Cloud Armor security policy."
  type        = string
  default     = "Cloud Armor security policy for Apigee external load balancer"
}

variable "rate_limit_count" {
  description = "Maximum requests per IP allowed within rate_limit_interval_sec (DDoS backstop; per-key quotas are enforced in Apigee)."
  type        = number
  default     = 10000
}

variable "rate_limit_interval_sec" {
  description = "Interval in seconds for per-IP rate limiting."
  type        = number
  default     = 60
}

variable "rate_limit_preview" {
  description = "Whether the per-IP rate limit throttle rule runs in preview (log-only) mode."
  type        = bool
  default     = true
}

variable "waf_preview" {
  description = "Whether the OWASP CRS WAF rules run in preview (log-only) mode."
  type        = bool
  default     = true
}
