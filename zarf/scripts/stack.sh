#!/usr/bin/env bash
# Manage scoped Linux processes, one Compose store and the run's labeled Docker resources.
set -euo pipefail
umask 077
root=$(pwd -P)
action=${1:-status}
mkdir -p "$root/.lab"
if [[ $action == test ]]; then
    dir=$(mktemp -d "$root/.lab/test-XXXXXXXX")
else
    dir="$root/.lab/demo"
    mkdir -p "$dir"
fi
exec 9>"$dir/lock"
flock -n 9 || { echo 'A stack operation is in progress' >&2; exit 1; }
random() { openssl rand -hex 24; }
if [[ ! -f $dir/config ]]; then
    case $action in up|test) ;; *) echo 'Run make up first.' >&2; exit 1 ;; esac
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
    POSTGRES_IMAGE=$POSTGRES_IMAGE CONTROL_PASSWORD=$CONTROL_PASSWORD docker compose -p "$RUN_ID" -f "$root/zarf/compose/control.yaml" "$@"
}
alive() {
    local name=$1 pid binary=worker
    if [[ $name == control ]]; then binary=control; fi
    [[ -s $dir/$name.pid ]] || return 1
    read -r pid <"$dir/$name.pid" || return 1
    [[ $pid =~ ^[0-9]+$ && -e /proc/$pid/exe && $(readlink "/proc/$pid/cwd") == "$dir" ]] || return 1
    [[ $(readlink "/proc/$pid/exe") == "$dir/bin/$binary" ]]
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
        alive control && curl -fsS "http://$API_ADDR/healthz" >/dev/null 2>&1 && return 0
        sleep .15
    done
    echo "Control failed to start. Inspect $dir/control.log" >&2
    return 1
}
drill() {
    API_ADDR="$API_ADDR" PROXY_ADDR="$PROXY_ADDR" OPERATOR_TOKEN="$OPERATOR_TOKEN" LAB_DIR="$dir" \
    WRITER_PASSWORD="$WRITER_PASSWORD" "$dir/bin/drill" "$@"
}
prepare() {
    local name token
    for name in control A B C; do
        if alive "$name"; then echo "Already running ($name). Use make status or make down." >&2; return 1; fi
    done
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
    [[ $(docker network inspect "$RUN_ID-workloads" -f '{{index .Labels "orch.run"}}') == "$RUN_ID" ]] || return 1
    rm -f "$dir/suspend" "$dir/A/partition"
    start_control
    for name in A B C; do
        token=TOKEN_$name
        launch "$name" worker "AGENT_DIR=$dir/$name" "NODE=$name" "AGENT_TOKEN=${!token}" \
            RPC_ADDR RUN_ID DB_IMAGE WEB_IMAGE WRITER_PASSWORD
    done
    drill seed
}
shutdown() {
    if alive control; then
        rm -f "$dir/A/partition"
        touch "$dir/suspend"
        drill drain
    fi
    for name in A B C control; do stop_process "$name"; done
    compose down
    echo "Stopped $RUN_ID. Both volumes and agent journals are retained."
}
clean_test() {
    local result=$? id
    set +e
    trap - EXIT
    for name in A B C control; do stop_process "$name" || result=1; done
    # The run ID is randomly generated for this one test, never read from the demo.
    while read -r id; do
        [[ -n $id ]] && docker rm -f "$id" >/dev/null || result=1
    done < <(docker ps -aq --filter "label=orch.run=$RUN_ID")
    compose down -v || result=1
    if docker volume ls -q --filter "label=orch.run=$RUN_ID" | grep -Fxq "$RUN_ID-v1"; then
        docker volume rm "$RUN_ID-v1" >/dev/null || result=1
    fi
    if [[ $(docker network inspect "$RUN_ID-workloads" -f '{{index .Labels "orch.run"}}' 2>/dev/null) == "$RUN_ID" ]]; then
        docker network rm "$RUN_ID-workloads" >/dev/null || result=1
    fi
    docker image rm "$RUN_ID-echo:local" >/dev/null 2>&1
    [[ -z $(docker ps -aq --filter "label=orch.run=$RUN_ID") && -z $(docker volume ls -q --filter "label=orch.run=$RUN_ID") ]] || result=1
    if (( result )); then echo "Failed. Private logs in $dir" >&2; fi
    exit "$result"
}
restart_control() {
    stop_process control
    start_control
    drill wait
}
case "$action" in
    up) prepare; drill status ;;
    down) shutdown ;;
    status|demo|rollout|wake) drill "$action" ;;
    restart) restart_control ;;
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
