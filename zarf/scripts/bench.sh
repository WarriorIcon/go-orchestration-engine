#!/usr/bin/env bash
# Allocate a unique short-lived control store for synthetic Sync traffic only.
set -euo pipefail
run=orch-bench-$(openssl rand -hex 8)
export POSTGRES_IMAGE=postgres@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6
export ORCH_STORE_DATABASE=$run
CONTROL_PASSWORD=$(openssl rand -hex 24)
export CONTROL_PASSWORD
compose() { docker compose -p "$run" -f zarf/compose/control.yaml "$@"; }
trap 'compose down -v' EXIT
compose up -d --wait --wait-timeout 60
addr=$(compose port store 5432)
[[ $addr =~ ^127\.0\.0\.1:[0-9]+$ ]]
ORCH_BENCH_RUN=$run ORCH_BENCH_DSN="postgres://postgres:$CONTROL_PASSWORD@$addr/$run?sslmode=disable&connect_timeout=2" \
  go run ./cmd/load "$@"
