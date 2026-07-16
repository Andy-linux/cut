#!/usr/bin/env bash
set -u
set -o pipefail

root=${R2_CLONE_ROOT:-/opt/pornpics-r2-clone}
interval=${R2_CLONE_FINALIZE_INTERVAL_SECONDS:-300}
run_id=${R2_CLONE_RUN_ID:-pornstars-cut-700w-to-pornpics-cropped-v1-20260716-v1}
expected_rows=${R2_CLONE_EXPECTED_ROWS:-6436400}
expected_bucket=${R2_CLONE_EXPECTED_BUCKET:-pornpics-cropped-v1}

mkdir -p "$root/state" "$root/logs" "$root/exports"
exec 9> "$root/state/finalize.lock"
if ! flock -n 9; then
    echo "another finalizer watcher already holds $root/state/finalize.lock" >&2
    exit 75
fi
exec > >(tee -a "$root/logs/finalize_watch.log") 2>&1

rm -f "$root/state/final_audit.exit" "$root/state/final_audit.done"
echo "$(date -u +%FT%TZ) waiting for full.exit"
while [[ ! -f "$root/state/full.exit" ]]; do
    sleep "$interval"
done

full_exit=$(tr -d '[:space:]' < "$root/state/full.exit")
if [[ "$full_exit" != "0" ]]; then
    rm -f "$root/state/final_audit.done"
    echo "$(date -u +%FT%TZ) full clone exited with $full_exit; final audit not run"
    printf '%s\n' "$full_exit" > "$root/state/final_audit.exit"
    exit "$full_exit"
fi

echo "$(date -u +%FT%TZ) full clone complete; starting final audit"
"$root/.venv/bin/python" "$root/app/r2_clone_finalize.py" \
    --state-db "$root/state/clone.sqlite" \
    --env-file "$root/config/target.env" \
    --run-id "$run_id" \
    --expected-bucket "$expected_bucket" \
    --expected-rows "$expected_rows" \
    --output-parquet "$root/exports/final_clone_manifest.parquet" \
    --output-json "$root/state/final_audit.json" \
    --sample-size 20
status=$?
rm -f "$root/state/final_audit.done"
printf '%s\n' "$status" > "$root/state/final_audit.exit"
if [[ "$status" == "0" ]]; then
    touch "$root/state/final_audit.done"
fi
exit "$status"
