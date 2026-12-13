#!/usr/bin/env bash
# Install pinned build tools outside the checkout and regenerate Go RPC types.
set -euo pipefail
dir="${XDG_CACHE_HOME:-$HOME/.cache}/go-orch/tools"
mkdir -p "$dir/bin"
export PATH="$dir/bin:$PATH" GOBIN="$dir/bin"
if [[ ! -x $dir/bin/protoc ]] || [[ $(protoc --version) != 'libprotoc 32.1' ]]; then
    [[ $(uname -sm) == 'Linux x86_64' ]] || { echo 'Install protoc 32.1 for your platform' >&2; exit 1; }
    curl -fsSL https://github.com/protocolbuffers/protobuf/releases/download/v32.1/protoc-32.1-linux-x86_64.zip -o "$dir/protoc.zip"
    echo "e9c129c176bb7df02546c4cd6185126ca53c89e7d2f09511e209319704b5dd7e  $dir/protoc.zip" | sha256sum -c -
    python3 -m zipfile -e "$dir/protoc.zip" "$dir"
    chmod u+x "$dir/bin/protoc"
fi
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
protoc --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative api/worker/v1/worker.proto
