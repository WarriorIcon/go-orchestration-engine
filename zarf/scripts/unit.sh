#!/usr/bin/env bash
# Keep decisions pure and exercise every native package with the race detector.
set -euo pipefail
unformatted=$(gofmt -l cmd internal integration product/fixture)
if [[ -n $unformatted ]]; then printf 'Format these files\n%s\n' "$unformatted" >&2; exit 1; fi
go mod verify
module=$(go list -m)
deps=$(go list -deps ./internal/controller ./internal/scheduler)
while read -r dep; do
    case "$dep" in
        "$module"/internal/controller|"$module"/internal/cluster|"$module"/internal/scheduler) ;;
        "$module"/*|net/http|database/sql|os/exec|github.com/lib/pq|google.golang.org/grpc*)
            echo "decision code imports $dep" >&2; exit 1 ;;
    esac
done <<< "$deps"
go vet ./...
go test -race -count=1 ./...
