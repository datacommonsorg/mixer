# Static egress NAT IP for Apigee us-central1 runtime instance.
# Phase 1: activate = false (reserves IP, no traffic change).
# Phase 2: activate = true  (routes Apigee egress through this IP once Mixer allowlist is attached).
resource "google_apigee_nat_address" "us_central1_egress" {
  name        = "apigee-egress-nat-us-central1"
  instance_id = "organizations/${var.project_id}/instances/us-central1"
  activate    = var.activate_static_nat

  depends_on = [module.apigee]
}

output "apigee_egress_nat_ip" {
  description = "Static egress NAT IP for Apigee us-central1 (add as /32 to Mixer Cloud Armor allowlist)."
  value       = google_apigee_nat_address.us_central1_egress.ip_address
}

output "apigee_egress_nat_state" {
  description = "Lifecycle state of the Apigee static NAT address (RESERVED or ACTIVE)."
  value       = google_apigee_nat_address.us_central1_egress.state
}
