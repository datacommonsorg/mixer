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

resource "google_compute_security_policy" "apigee" {
  name        = var.name
  description = var.description
  type        = "CLOUD_ARMOR"

  # OWASP CRS rules (preview controlled by var.waf_preview).
  # Evaluated before the catch-all throttle rule so conform_action = "allow"
  # does not short-circuit WAF inspection once enforced.
  # sqli-v33-stable and rfi-v33-stable are intentionally omitted due to known
  # false positives on Data Commons DCIDs containing ->/<- and URL parameters.
  # owasp-crs-v030301-id941130-xss is opted out due to false positives on
  # legitimate POST /v2/node property expressions during preview soak.
  rule {
    action      = "deny(403)"
    priority    = 1000
    preview     = var.waf_preview
    description = "OWASP CRS XSS rule"

    match {
      expr {
        expression = "evaluatePreconfiguredWaf('xss-v33-stable', {'opt_out_rule_ids': ['owasp-crs-v030301-id941130-xss']})"
      }
    }
  }

  rule {
    action      = "deny(403)"
    priority    = 1100
    preview     = var.waf_preview
    description = "OWASP CRS LFI rule"

    match {
      expr {
        expression = "evaluatePreconfiguredWaf('lfi-v33-stable')"
      }
    }
  }

  # Catch-all per-IP rate limit throttle (preview controlled by var.rate_limit_preview).
  rule {
    action      = "throttle"
    priority    = 2000
    preview     = var.rate_limit_preview
    description = "Per-IP rate limit throttle (${var.rate_limit_count} req / ${var.rate_limit_interval_sec}s)"

    match {
      versioned_expr = "SRC_IPS_V1"
      config {
        src_ip_ranges = ["*"]
      }
    }

    rate_limit_options {
      conform_action = "allow"
      exceed_action  = "deny(429)"
      enforce_on_key = "IP"

      rate_limit_threshold {
        count        = var.rate_limit_count
        interval_sec = var.rate_limit_interval_sec
      }
    }
  }

  rule {
    action      = "allow"
    priority    = 2147483647
    description = "Default allow rule"

    match {
      versioned_expr = "SRC_IPS_V1"
      config {
        src_ip_ranges = ["*"]
      }
    }
  }
}
