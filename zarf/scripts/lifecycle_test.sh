#!/usr/bin/env bash
# Exercise process loss and shutdown retry against a fresh, disposable stack only.
if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    exec bash zarf/scripts/stack.sh lifecycle
fi
[[ $action == lifecycle && $dir == "$root"/.lab/test-* ]] || exit 1

prepare
original=$(docker ps -q --no-trunc --filter "label=orch.run=$RUN_ID" | sort)
[[ $(wc -w <<< "$original") == 3 ]]
images=$(cat "$dir/images")
stop_process A
stop_process control
unset WEB_IMAGE DB_IMAGE
prepare
drill wait
recovered=$(docker ps -q --no-trunc --filter "label=orch.run=$RUN_ID" | sort)
[[ $original == "$recovered" && $images == "$(cat "$dir/images")" ]]
echo 'Recovered missing controller and A with all three original runtime IDs.'

stop_process control
shutdown
verify_metadata
verify_empty
[[ ! -e $dir/images && -s $dir/A/journal.json ]]
echo 'Shutdown recovered the missing controller and cleared every managed attempt.'

# Reuse a cleanly stopped demo, then simulate a corrupted image record.
prepare
stop_process A
mv "$dir/images" "$dir/images.saved"
printf 'invalid\n' >"$dir/images"
set +e
(trap - EXIT; set -e; shutdown)
refusal=$?
set -e
[[ $refusal != 0 && -e $dir/suspend && -e $dir/images ]]
mv "$dir/images.saved" "$dir/images"
shutdown
verify_empty
verify_metadata
echo 'An unverifiable shutdown failed safely. Retry rejoined A and finished the drain.'
