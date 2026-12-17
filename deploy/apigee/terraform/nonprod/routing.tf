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

locals {
  apigee_service_id = "projects/${var.project_id}/global/backendServices/${var.apigee_backend_service_name}"

  apigee_matchers = {
    "matcher-api" = {
      hostname = var.api_hostname
      prefix   = "/api/"
    }
  }
}

resource "google_compute_url_map" "apigee_lb" {
  default_service = local.apigee_service_id
  name            = var.apigee_lb_url_map_name

  dynamic "host_rule" {
    for_each = local.apigee_matchers
    iterator = each
    content {
      hosts        = [each.value.hostname]
      path_matcher = each.key
    }
  }

  host_rule {
    hosts        = [var.auth_hostname]
    path_matcher = "matcher-auth"
  }

  dynamic "path_matcher" {
    for_each = local.apigee_matchers
    iterator = each
    content {
      default_service = local.apigee_service_id
      name            = each.key

      route_rules {
        match_rules {
          prefix_match = "/healthz/ingress"
        }

        priority = 1

        route_action {
          weighted_backend_services {
            backend_service = local.apigee_service_id
            weight          = 100
          }
        }
      }

      route_rules {
        match_rules {
          prefix_match = "/"
        }

        priority = 2

        route_action {
          url_rewrite {
            path_prefix_rewrite = each.value.prefix
          }

          weighted_backend_services {
            backend_service = local.apigee_service_id
            weight          = 100
          }
        }
      }
    }
  }

  path_matcher {
    default_service = var.auth_backend_service_id
    name            = "matcher-auth"

    route_rules {
      match_rules {
        ignore_case  = true
        prefix_match = "/oauth/callback"
      }

      priority = 1
      service  = var.auth_callback_backend_service_id
    }
  }
}

resource "google_compute_url_map" "apigee_http_redirect" {
  name = "apigee-http-redirect"

  default_url_redirect {
    https_redirect         = true
    redirect_response_code = "PERMANENT_REDIRECT"
    strip_query            = false
  }
}

resource "google_compute_target_http_proxy" "apigee_http_proxy" {
  name    = var.apigee_http_proxy_name
  url_map = google_compute_url_map.apigee_http_redirect.id

  lifecycle {
    prevent_destroy = true
  }
}

module "cloud_armor" {
  source             = "../modules/cloud_armor"
  rate_limit_count   = var.cloud_armor_rate_limit_count
  rate_limit_preview = var.cloud_armor_rate_limit_preview
  waf_preview        = var.cloud_armor_waf_preview
}

resource "google_compute_backend_service" "apigee_backend_service" {
  name                  = var.apigee_backend_service_name
  load_balancing_scheme = "EXTERNAL_MANAGED"
  locality_lb_policy    = "ROUND_ROBIN"
  port_name             = "http"
  protocol              = "HTTPS"
  session_affinity      = "NONE"
  # Matches imported live value and proxy_endpoints/api.xml's streaming cap; api.template.xml and ESP enforce 300s.
  timeout_sec                     = 86400
  connection_draining_timeout_sec = 0
  security_policy                 = module.cloud_armor.self_link

  backend {
    balancing_mode  = "UTILIZATION"
    capacity_scaler = 1
    group           = "projects/${var.project_id}/regions/us-central1/networkEndpointGroups/${var.apigee_neg_name}"
  }

  log_config {
    enable        = true
    optional_mode = "EXCLUDE_ALL_OPTIONAL"
    sample_rate   = 1
  }

  lifecycle {
    prevent_destroy = true
  }
}
