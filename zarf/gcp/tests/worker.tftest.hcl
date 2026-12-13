# Exercise the replacement inputs and network boundary without Google credentials or API calls.
mock_provider "google" {}

variables {
  project_id   = "orch-lab-example"
  zone         = "us-central1-a"
  worker_image = "orch-worker-1234567890ab"
}

run "stateless_worker" {
  command = plan
  assert {
    condition = (
      !google_compute_network.lab.auto_create_subnetworks &&
      google_compute_network.lab.delete_default_routes_on_create &&
      length(google_compute_instance.worker_b.network_interface[0].access_config) == 0
    )
    error_message = "The test worker must have a private network without an external IP."
  }
  assert {
    condition = (
      google_compute_instance.worker_b.boot_disk[0].auto_delete &&
      google_compute_instance.worker_b.boot_disk[0].initialize_params[0].image == "projects/orch-lab-example/global/images/orch-worker-1234567890ab" &&
      terraform_data.release.triggers_replace == var.worker_image
    )
    error_message = "A release must determine the disposable boot image and replacement trigger."
  }
}

run "reject_floating_reference" {
  command = plan
  variables {
    worker_image = "orch-worker-latest"
  }
  expect_failures = [var.worker_image]
}
