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

import {
  to = google_compute_url_map.apigee_lb_url_map
  id = var.apigee_lb_url_map_name
}

import {
  to = module.apigee.google_apigee_instance_attachment.instance_attachments["us-central1-main"]
  # Manually-created attachment for us-central1 and `main` environment.
  # ID fetched with https://cloud.google.com/apigee/docs/reference/apis/apigee/rest/v1/organizations.instances.attachments/list
  id = "organizations/datcom-apigee/instances/us-central1/attachments/80ad933e-9cef-441a-876a-99d624ef3765"
}

import {
  to = google_compute_target_http_proxy.apigee_http_proxy
  id = var.apigee_http_proxy_name
}

import {
  to = google_compute_backend_service.apigee_backend_service
  id = var.apigee_backend_service_name
}
