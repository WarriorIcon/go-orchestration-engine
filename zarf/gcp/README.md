# Replacing a stateless worker host

This optional example separates image preparation from host replacement. Ansible stages a Linux worker on an existing disposable builder. Terraform declares one private Compute Engine VM for worker B, its service account, network and subnet. A release change replaces the VM and discards its boot disk. Never attach the writer volume or any data that must survive a rebuild.

**The VM stays unenrolled.** The Go agent and proxy currently accept loopback endpoints. This example creates no control plane, workload registration, credential distribution or cross-host routing. It does not demonstrate running a VM as a scheduled workload.

## Validate without deploying

From this directory, use Terraform 1.13.x and ansible-core 2.20. Initialization needs registry access or a populated local provider mirror. The [mock provider](https://developer.hashicorp.com/terraform/language/tests/mocking) tests generate plans locally.

```sh
terraform fmt -check -recursive
terraform init -backend=false -lockfile=readonly
terraform validate
terraform test
ansible-playbook -i orchestration_image_builders, --syntax-check image.yml
```

The tests check the network configuration, boot image, replacement trigger and rejection of a floating image tag. Syntax checking cannot establish package availability, idempotence or guest boot health.

## Prepare a candidate image

1. Choose an isolated amd64 Debian image builder with systemd, Python, a trusted apt snapshot and enough space for Docker. Record the base image ID, snapshot and package versions. Validate the exact [docker.io package version](https://docs.ansible.com/projects/ansible/latest/collections/ansible/builtin/apt_module.html) in the chosen snapshot.
2. From the repository root, build a Linux worker with `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -o /tmp/orch-worker ./cmd/worker`. Compare its SHA-256 against the reviewed release manifest. Keep binary paths and inventory outside the repository.
3. Put only the builder in the Ansible group `orchestration_image_builders`. Set `disposable_builder=true`, `worker_binary` to the absolute controller-side path, `worker_sha256` to the expected checksum and `docker_package_version` to the exact version. Use separate inventory credentials for the builder. Run `image.yml` twice against the same guest and require zero changes on the second pass. Check that the installed service is disabled and no journal or worker credentials exist.
4. Remove builder-specific identities and temporary files using the base image's preparation procedure. Shut down the builder and capture a Secure Boot-compatible image fitting a 20 GiB boot disk. Name it `orch-worker-<release-hash>` using 12–40 lowercase hex characters derived from the complete release manifest. Record the image's numeric ID. Never reuse a release name or bake a service account key, runtime token or database password.

## Review a replacement

Use a disposable project with Compute Engine and IAM enabled, a cost ceiling, a cleanup deadline and restricted Terraform state storage. Supply `project_id`, `zone` and `worker_image` privately. Verify the image name still resolves to the recorded ID. Review the plan before any billable action. This configuration grants no IAM roles, opens no inbound firewall rules and provides no public IP or internet gateway route. The Docker group grants host-level control and belongs only on a dedicated worker.

For a future live drill, first provide authenticated private control and serving paths, verify node identity at enrollment, distribute short-lived credentials, preload approved workload images and define journal recovery. Drain B and confirm its reservations and mounts have cleared. Reject any change involving A or V1. Record the old instance ID, release and last accepted session. Change the image input and confirm the plan replaces only the release marker and B. After replacement, compare instance IDs, reject the old session and require fresh inventory plus two successful probes before re-admission. If enrollment fails, leave B drained and restore the prior reviewed image through the same replacement procedure.

Review teardown against the dedicated state. Confirm deletion of the test VM, boot disk, account, subnet and network. Builder resources, captured images and retained state have separate lifecycles and can continue to incur charges.
