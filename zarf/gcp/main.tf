# Replace a single stateless worker from a reviewed image in a private, isolated network.
terraform {
  required_version = "~> 1.13.0"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "7.10.0"
    }
  }
}

variable "project_id" {
  description = "Existing disposable Google Cloud project with Compute Engine and IAM enabled."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{4,28}[a-z0-9]$", var.project_id))
    error_message = "Use an explicit project ID."
  }
}

variable "zone" {
  description = "Choose a zone after reviewing project quotas and cost."
  type        = string
  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]+-[a-z]$", var.zone))
    error_message = "Use a Compute Engine zone such as us-central1-a."
  }
}

variable "worker_image" {
  description = "An image named orch-worker- followed by 12 to 40 lower-case release hash characters."
  type        = string
  validation {
    condition     = can(regex("^orch-worker-[0-9a-f]{12,40}$", var.worker_image))
    error_message = "Use the release-specific image name in the selected project. Families and mutable aliases are invalid."
  }
}

locals {
  region = substr(var.zone, 0, length(var.zone) - 2)
  image  = "projects/${var.project_id}/global/images/${var.worker_image}"
}

provider "google" {
  project = var.project_id
  region  = local.region
  zone    = var.zone
}

resource "google_compute_network" "lab" {
  name                            = "orch-lab"
  auto_create_subnetworks         = false
  delete_default_routes_on_create = true
}

resource "google_compute_subnetwork" "workers" {
  name          = "orch-workers"
  network       = google_compute_network.lab.id
  region        = local.region
  ip_cidr_range = "10.87.0.0/24"
}

resource "google_service_account" "worker_b" {
  account_id   = "orch-worker-b"
  display_name = "Orchestration lab worker B"
}

# A changed release intentionally replaces the boot disk and VM. Keep the identity stable.
resource "terraform_data" "release" {
  triggers_replace = var.worker_image
}

resource "google_compute_instance" "worker_b" {
  name         = "orch-worker-b"
  machine_type = "e2-medium"
  zone         = var.zone
  labels = {
    experiment = "orchestration"
    release    = var.worker_image
  }

  boot_disk {
    auto_delete = true
    initialize_params {
      image = local.image
      type  = "pd-balanced"
      size  = 20
    }
  }
  network_interface {
    subnetwork = google_compute_subnetwork.workers.id
  }
  service_account {
    email  = google_service_account.worker_b.email
    scopes = ["https://www.googleapis.com/auth/logging.write"]
  }
  metadata = {
    block-project-ssh-keys = "TRUE"
    enable-oslogin         = "TRUE"
  }
  shielded_instance_config {
    enable_secure_boot          = true
    enable_vtpm                 = true
    enable_integrity_monitoring = true
  }
  lifecycle {
    replace_triggered_by = [terraform_data.release]
  }
}

output "worker_instance_id" {
  description = "Record before and after replacement to distinguish VM incarnation from logical worker B."
  value       = google_compute_instance.worker_b.instance_id
}
