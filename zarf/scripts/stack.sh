#!/usr/bin/env bash
# Manage scoped Linux processes, one Compose store and the run's labeled Docker resources.
set -euo pipefail
umask 077
root=$(pwd -P)
action=${1:-status}
mkdir -p "$root/.lab"
if [[ $action == test || $action == lifecycle ]]; then
    dir=$(mktemp -d "$root/.lab/test-XXXXXXXX")
else
    dir="$root/.lab/demo"
    mkdir -p "$dir"
fi
exec 9>"$dir/lock"
flock -n 9 || { echo 'A stack operation is in progress' >&2; exit 1; }
random() { openssl rand -hex 24; }
if [[ ! -f $dir/config ]]; then
    case $action in up|test|lifecycle) ;; *) echo 'Run make up first.' >&2; exit 1 ;; esac
    {
        printf 'RUN_ID=orch-%s\n' "$(openssl rand -hex 8)"
        for k in CONTROL_PASSWORD WRITER_PASSWORD TOKEN_A TOKEN_B TOKEN_C OPERATOR_TOKEN; do
            printf '%s=%s\n' "$k" "$(random)"
        done
        python3 - <<'PY'
import socket
listeners = [socket.socket() for _ in range(3)]
for listener, key in zip(listeners, ("API_ADDR", "RPC_ADDR", "PROXY_ADDR")):
    listener.bind(("127.0.0.1", 0))
    print(f"{key}=127.0.0.1:{listener.getsockname()[1]}")
PY
    } >"$dir/config.tmp"
    mv "$dir/config.tmp" "$dir/config"
fi
source "$dir/config"
[[ $RUN_ID =~ ^orch-[0-9a-f]{16}$ ]] || exit 1
POSTGRES_IMAGE=postgres@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6
compose() {
    ORCH_STORE_DATABASE=postgres POSTGRES_IMAGE=$POSTGRES_IMAGE CONTROL_PASSWORD=$CONTROL_PASSWORD docker compose -p "$RUN_ID" -f "$root/zarf/compose/control.yaml" "$@"
}
alive() {
    local name=$1 pid binary=worker
    if [[ $name == control ]]; then binary=control; fi
    [[ -s $dir/$name.pid ]] || return 1
    read -r pid <"$dir/$name.pid" || return 1
    [[ $pid =~ ^[0-9]+$ && -e /proc/$pid/exe && $(readlink "/proc/$pid/cwd") == "$dir" ]] || return 1
    [[ $(readlink "/proc/$pid/exe") == "$dir/bin/$binary" ]] || return 1
    if [[ $name == control ]]; then
        grep -zFxq "API_ADDR=$API_ADDR" "/proc/$pid/environ" 2>/dev/null
    else
        grep -zFxq "RUN_ID=$RUN_ID" "/proc/$pid/environ" 2>/dev/null &&
            grep -zFxq "NODE=$name" "/proc/$pid/environ" 2>/dev/null
    fi
}
stop_process() {
    local name=$1 pid
    alive "$name" || return 0
    read -r pid <"$dir/$name.pid"
    kill -TERM "$pid"
    for _ in {1..100}; do alive "$name" || return 0; sleep .1; done
    echo "Timed out stopping $name" >&2
    return 1
}
launch() {
    local name=$1 binary=$2
    shift 2
    (
        cd "$dir"
        exec 9>&-
        export "$@"
        exec nohup "$dir/bin/$binary" </dev/null >>"$dir/$name.log" 2>&1
    ) &
    echo "$!" >"$dir/$name.pid"
}
start_control() {
    local addr
    addr=$(compose port store 5432)
    [[ $addr =~ ^127\.0\.0\.1:[0-9]+$ ]] || return 1
    launch control control "DATABASE_URL=postgres://postgres:$CONTROL_PASSWORD@$addr/postgres?sslmode=disable&connect_timeout=2" \
        API_ADDR PROXY_ADDR RPC_ADDR TOKEN_A TOKEN_B TOKEN_C OPERATOR_TOKEN
    for _ in {1..80}; do
        alive control && curl -fsS --max-time 2 "http://$API_ADDR/healthz" >/dev/null 2>&1 && return 0
        sleep .15
    done
    echo "Control failed to start. Inspect $dir/control.log" >&2
    return 1
}
drill() {
    API_ADDR="$API_ADDR" PROXY_ADDR="$PROXY_ADDR" OPERATOR_TOKEN="$OPERATOR_TOKEN" LAB_DIR="$dir" \
    WRITER_PASSWORD="$WRITER_PASSWORD" "$dir/bin/drill" "$@"
}
# An empty command substitution can also mean that Docker is unavailable.
# Verify command status before treating an empty listing as proof of absence.
verify_empty() {
    local owned mounted
    owned=$(docker ps -aq --no-trunc --filter "label=orch.run=$RUN_ID") || return 1
    mounted=$(docker ps -aq --no-trunc --filter "volume=$RUN_ID-v1") || return 1
    if [[ -n $owned || -n $mounted ]]; then
        echo "Workloads or V1 mounts remain for $RUN_ID. Inspect the run before retrying." >&2
        return 1
    fi
}
verify_metadata() {
    local owner
    owner=$(docker volume inspect "${RUN_ID}_metadata" -f '{{index .Labels "com.docker.compose.project"}}/{{index .Labels "com.docker.compose.volume"}}') || return 1
    [[ $owner == "$RUN_ID/metadata" ]] || { echo 'Control volume ownership mismatch.' >&2; return 1; }
}
verify_network() {
    local owner
    owner=$(docker network inspect "$RUN_ID-workloads" -f '{{index .Labels "orch.run"}}') || return 1
    [[ $owner == "$RUN_ID" ]] || { echo 'Workload network ownership mismatch.' >&2; return 1; }
}
no_processes() {
    local name
    for name in control A B C; do
        if alive "$name"; then
            echo "Process $name is still active. Inspect $dir before retrying." >&2
            return 1
        fi
        if [[ -e $dir/$name/agent.lock ]] && ! flock -n "$dir/$name/agent.lock" true; then
            echo "Cannot confirm $name released its journal lock." >&2
            return 1
        fi
    done
}
load_images() {
    local run extra image actual
    read -r run WEB_IMAGE DB_IMAGE extra <"$dir/images" || return 1
    [[ $run == "$RUN_ID" && -z $extra ]] || return 1
    for image in "$WEB_IMAGE" "$DB_IMAGE"; do
        [[ $image =~ ^sha256:[0-9a-f]{64}$ ]] || return 1
        actual=$(docker image inspect "$image" -f '{{.Id}}') || return 1
        [[ $actual == "$image" ]] || return 1
    done
}
build_stack() {
    no_processes
    verify_empty
    # An existing journal depends on its original control database. Never
    # silently replace a lost metadata volume with a blank store.
    if [[ -e $dir/A/agent.lock || -e $dir/B/agent.lock || -e $dir/C/agent.lock ]]; then
        verify_metadata
    fi
    mkdir -p "$dir"/{A,B,C,bin,build}
    go build -o "$dir/bin/" ./cmd/control ./cmd/worker ./cmd/drill
    CGO_ENABLED=0 go build -trimpath -o "$dir/build/echo" ./cmd/echo
    docker build --quiet --tag "$RUN_ID-echo:local" -f zarf/docker/echo.Dockerfile "$dir/build" >/dev/null
    compose up -d --wait --wait-timeout 75
    WEB_IMAGE=$(docker image inspect "$RUN_ID-echo:local" -f '{{.Id}}')
    DB_IMAGE=$(docker image inspect "$POSTGRES_IMAGE" -f '{{.Id}}')
    if ! docker network inspect "$RUN_ID-workloads" >/dev/null 2>&1; then
        docker network create --label "orch.run=$RUN_ID" "$RUN_ID-workloads" >/dev/null
    fi
    verify_metadata
    verify_network
    # This file covers the entire interval in which assignments can exist.
    # A rebuilt echo image may have a different ID even with identical source.
    rm -f "$dir/suspend"
    printf '%s %s %s\n' "$RUN_ID" "$WEB_IMAGE" "$DB_IMAGE" >"$dir/images.tmp"
    mv "$dir/images.tmp" "$dir/images"
}
start_worker() {
    local name=$1 token=TOKEN_$1
    if [[ -f $dir/$name.started || -s $dir/$name/agent.lock ]]; then
        [[ -s $dir/$name/journal.json && -s $dir/$name/agent.lock ]] || {
            echo "Missing $name journal or lock. Inspect the original worker state before retrying." >&2
            return 1
        }
    fi
    if [[ -e $dir/$name/agent.lock ]] && ! flock -n "$dir/$name/agent.lock" true; then
        echo "Cannot establish exclusive ownership of $name. Verify the worker PID and journal." >&2
        return 1
    fi
    launch "$name" worker "AGENT_DIR=$dir/$name" "NODE=$name" "AGENT_TOKEN=${!token}" \
        RPC_ADDR RUN_ID DB_IMAGE WEB_IMAGE WRITER_PASSWORD
    for _ in {1..50}; do
        sleep .1
        if alive "$name" && [[ -s $dir/$name/agent.lock && -s $dir/$name/journal.json ]]; then
            touch "$dir/$name.started"
            return 0
        fi
    done
    echo "Worker $name failed to start. Inspect $dir/$name.log" >&2
    return 1
}
recover_stack() {
    local name store
    load_images || { echo "Cannot verify the active image IDs in $dir/images. Preserve the run and journals." >&2; return 1; }
    verify_metadata
    verify_network
    for name in worker control drill; do
        [[ -x $dir/bin/$name ]] || { echo "Missing original binary $name." >&2; return 1; }
    done
    store=$(compose ps -q --status running store)
    if [[ -z $store ]]; then
        # A restarted store can receive a different loopback port.
        stop_process control
        compose up -d --no-recreate --wait --wait-timeout 75
    fi
    if ! alive control; then start_control; fi
    for name in A B C; do
        if alive "$name"; then continue; fi
        start_worker "$name"
    done
}
prepare() {
    if [[ ! -e $dir/images ]]; then
        build_stack
    elif [[ -e $dir/suspend ]]; then
        echo 'Shutdown is incomplete. Resolve the reported issue and retry make down first.' >&2
        return 1
    fi
    rm -f "$dir/A/partition"
    recover_stack
    drill seed
}
shutdown() {
    local name
    if [[ -e $dir/images ]]; then
        # Suspend before recovery. A restart during shutdown must not create
        # additional replicas or restart a previously stopped writer.
        touch "$dir/suspend"
        rm -f "$dir/A/partition"
        recover_stack
        drill drain
        verify_empty
        for name in A B C control; do stop_process "$name"; done
    fi
    no_processes
    verify_empty
    compose down
    verify_empty
    rm -f "$dir/images"
    echo "Stopped $RUN_ID. Both volumes and agent journals are retained."
}
clean_test() {
    local result=$? id owned volumes name
    set +e
    trap - EXIT
    for name in A B C control; do stop_process "$name" || result=1; done
    # The run ID is randomly generated for this one test, never read from the demo.
    owned=$(docker ps -aq --no-trunc --filter "label=orch.run=$RUN_ID") || result=1
    while read -r id; do
        [[ -n $id ]] || continue
        [[ $id =~ ^[0-9a-f]{64}$ ]] && docker rm -f "$id" >/dev/null || result=1
    done <<< "$owned"
    compose down -v || result=1
    if docker volume ls -q --filter "label=orch.run=$RUN_ID" | grep -Fxq "$RUN_ID-v1"; then
        docker volume rm "$RUN_ID-v1" >/dev/null || result=1
    fi
    if [[ $(docker network inspect "$RUN_ID-workloads" -f '{{index .Labels "orch.run"}}' 2>/dev/null) == "$RUN_ID" ]]; then
        docker network rm "$RUN_ID-workloads" >/dev/null || result=1
    fi
    docker image rm "$RUN_ID-echo:local" >/dev/null 2>&1
    verify_empty || result=1
    volumes=$(docker volume ls -q --filter "label=orch.run=$RUN_ID") || result=1
    [[ -z $volumes ]] || result=1
    if (( result )); then echo "Failed. Private logs in $dir" >&2; fi
    exit "$result"
}
restart_control() {
    [[ -s $dir/images && ! -e $dir/suspend ]] || { echo 'No active run or shutdown incomplete.' >&2; return 1; }
    load_images || { echo 'Cannot verify active image IDs.' >&2; return 1; }
    stop_process control
    recover_stack
    drill wait
}
case "$action" in
    up) prepare; drill status ;;
    down) shutdown ;;
    status|demo|rollout|wake) drill "$action" ;;
    restart) restart_control ;;
    lifecycle)
        trap clean_test EXIT
        source "$root/zarf/scripts/lifecycle_test.sh"
        ;;
    test)
        trap clean_test EXIT
        prepare
        API_ADDR="$API_ADDR" PROXY_ADDR="$PROXY_ADDR" OPERATOR_TOKEN="$OPERATOR_TOKEN" \
           LAB_DIR="$dir" WRITER_PASSWORD="$WRITER_PASSWORD" RUN_ID="$RUN_ID" \
           go test -tags=integration -count=1 -v -timeout=4m ./integration
        restart_control
        drill verify
        touch "$dir/suspend"
        drill drain
        ;;
    *) echo 'Unknown stack operation' >&2; exit 2 ;;
esac
