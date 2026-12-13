#!/usr/bin/env bash
# Verify the GraphQL adapter against throwaway Go controllers without a local Node installation.
set -euo pipefail
cd "$(dirname "$0")"
scratch=$(mktemp -d)
trap 'rm -f -- "$scratch/fixture"; rmdir -- "$scratch"' EXIT
CGO_ENABLED=0 go build -o "$scratch/fixture" ./fixture
node_image=node:24-alpine@sha256:0b019592717d952c939500c73f855a8441f7b6d0b9ad4b4cdcaf086c7de477c4
docker run --rm --user "$(id -u):$(id -g)" \
    --mount "type=bind,src=$PWD,dst=/src,readonly" \
    --mount "type=bind,src=$scratch,dst=/tools,readonly" \
    -e GO_API_FIXTURE=/tools/fixture -e npm_config_cache=/tmp/npm-cache \
    "$node_image" sh -ec '
        mkdir /tmp/test
        cd /tmp/test
        cp /src/*.ts /src/package*.json /src/tsconfig.json .
        npm ci --ignore-scripts --no-fund --no-audit
        npm test
    '
