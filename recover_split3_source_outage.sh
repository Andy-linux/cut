#!/usr/bin/env bash
set -euo pipefail

ROOT=/opt/pornpics-cut-700w
KEY=/root/.ssh/cut_coordinator_ed25519
PHASE=split_3_remaining
GENERATION=v2
RECOVERY_ID=split3_source_outage_retry
RECOVERY_STATE="${ROOT}/state/${RECOVERY_ID}.json"
RECOVERY_LOG="${ROOT}/logs/${RECOVERY_ID}.log"
RECOVERY_LOCK="${ROOT}/state/${RECOVERY_ID}.lock"
ALL_NODES=(node32 node16 node8a node8b)
AFFECTED_NODES=(node32 node16 node8a node8b)
declare -A HOSTS=(
  [node16]=86.38.238.33
  [node8a]=31.22.104.66
  [node8b]=31.22.104.140
)
SSH_OPTS=(
  -i "${KEY}"
  -o BatchMode=yes
  -o StrictHostKeyChecking=yes
  -o ConnectTimeout=10
  -o ServerAliveInterval=15
  -o ServerAliveCountMax=3
)

exec 9>"${RECOVERY_LOCK}"
if ! flock -n 9; then
  echo "recovery already running" >&2
  exit 75
fi

log() {
  printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" \
    | tee -a "${RECOVERY_LOG}"
}

node_exec() {
  local node=$1
  shift
  if [[ "${node}" == node32 ]]; then
    bash -lc "$*"
  else
    ssh "${SSH_OPTS[@]}" "root@${HOSTS[${node}]}" "$@"
  fi
}

write_state() {
  local status=$1
  local step=$2
  local message=$3
  local now
  now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  jq -n \
    --arg status "${status}" \
    --arg step "${step}" \
    --arg message "${message}" \
    --arg heartbeat "${now}" \
    '{
      schema_version: 1,
      recovery_id: "split3_source_outage_retry",
      phase: "split_3_remaining",
      generation: "v2",
      status: $status,
      step: $step,
      message: $message,
      affected_nodes: ["node32", "node16", "node8a", "node8b"],
      last_heartbeat: $heartbeat
    }' > "${RECOVERY_STATE}.tmp"
  mv -f "${RECOVERY_STATE}.tmp" "${RECOVERY_STATE}"
}

read_exit() {
  local node=$1
  local path="${ROOT}/state/${PHASE}_${node}_${GENERATION}_exit.code"
  node_exec "${node}" \
    "if [[ -f '${path}' ]]; then tr -d '[:space:]' < '${path}'; fi" \
    2>/dev/null || true
}

is_running() {
  local node=$1
  node_exec "${node}" \
    "pgrep -af 'supervise_shard.sh ${PHASE} ${node}' \
      | grep -v grep >/dev/null" \
    2>/dev/null
}

wait_for_nodes_to_finish() {
  local -a nodes=("$@")
  local last_log=0
  while true; do
    local pending=0
    local node rc
    for node in "${nodes[@]}"; do
      rc=$(read_exit "${node}")
      if [[ -z "${rc}" ]] || is_running "${node}"; then
        pending=$((pending + 1))
      fi
    done
    if [[ "${pending}" -eq 0 ]]; then
      return 0
    fi
    if (( $(date +%s) - last_log >= 300 )); then
      log "waiting for ${pending}/${#nodes[@]} node(s) to finish"
      last_log=$(date +%s)
    fi
    write_state running wait_current_run \
      "coordinator paused; waiting for ${pending}/${#nodes[@]} node(s)"
    sleep 30
  done
}

validate_safe_exit_codes() {
  local -a nodes=("$@")
  local node rc
  for node in "${nodes[@]}"; do
    rc=$(read_exit "${node}")
    if [[ "${rc}" != 0 && "${rc}" != 2 ]]; then
      log "unsafe exit: node=${node} rc=${rc:-missing}"
      write_state blocked validate_exit \
        "unsafe exit node=${node} rc=${rc:-missing}"
      return 1
    fi
  done
}

probe_source_node() {
  local node=$1
  local name="${PHASE}_${node}_${GENERATION}"
  local failed="${ROOT}/logs/${name}_failed.jsonl"

  node_exec "${node}" \
    "python3 - <<'PY'
import json
import subprocess

failed = '${failed}'
urls = []
with open(failed, encoding='utf-8') as source:
    for line in source:
        record = json.loads(line)
        if record.get('stage') != 'download':
            continue
        error = str(record.get('error', ''))
        prefix = '下载失败: '
        marker = ' 错误:'
        if error.startswith(prefix) and marker in error:
            # The log format is "下载失败: <url>, 错误: ...". Strip the
            # separator so the health probe does not request "<url>,".
            url = error[len(prefix):].split(marker, 1)[0].rstrip(' ,')
            if url not in urls:
                urls.append(url)

urls = urls[-3:]
if not urls:
    print('blocked no_download_urls')
    raise SystemExit(1)

codes = []
for url in urls:
    result = subprocess.run(
        [
            'curl', '-L', '--range', '0-0',
            '--connect-timeout', '5', '--max-time', '20',
            '-sS', '-o', '/dev/null', '-w', '%{http_code}', url,
        ],
        text=True,
        capture_output=True,
    )
    code = result.stdout.strip() if result.returncode == 0 else 'curl_error'
    codes.append(code)

safe = all(code in {'200', '206'} for code in codes)
print(('safe ' if safe else 'blocked ') + ','.join(codes))
raise SystemExit(0 if safe else 1)
PY"
}

wait_for_source_restore() {
  local consecutive_safe=0
  local last_log=0
  while true; do
    local safe_nodes=0
    local node result
    local -a results=()
    for node in "${AFFECTED_NODES[@]}"; do
      result=$(probe_source_node "${node}" 2>/dev/null || true)
      results+=("${node}:${result:-probe_error}")
      if [[ "${result}" == safe* ]]; then
        safe_nodes=$((safe_nodes + 1))
      fi
    done

    if [[ "${safe_nodes}" -eq "${#AFFECTED_NODES[@]}" ]]; then
      consecutive_safe=$((consecutive_safe + 1))
    else
      consecutive_safe=0
    fi

    if (( $(date +%s) - last_log >= 300 )); then
      log "source probe safe_nodes=${safe_nodes}/${#AFFECTED_NODES[@]} consecutive=${consecutive_safe} ${results[*]}"
      last_log=$(date +%s)
    fi
    write_state running wait_source_restore \
      "safe_nodes=${safe_nodes}/${#AFFECTED_NODES[@]} consecutive=${consecutive_safe}"

    if [[ "${consecutive_safe}" -ge 2 ]]; then
      return 0
    fi
    sleep 300
  done
}

prepare_retry_node() {
  local node=$1
  local name="${PHASE}_${node}_${GENERATION}"
  local failed="${ROOT}/logs/${name}_failed.jsonl"
  local success="${ROOT}/logs/${name}_success.jsonl"
  local metadata="${ROOT}/state/${name}_run_metadata.json"
  local exit_file="${ROOT}/state/${name}_exit.code"
  local plan="${ROOT}/state/${name}_source_outage_retry_plan.json"
  local targets="${ROOT}/state/${name}_source_outage_retry_targets.tsv"
  local stamp
  stamp=$(date -u +%Y%m%dT%H%M%SZ)

  node_exec "${node}" \
    "set -e;
     jq -r 'select(.stage == \"download\") |
       [.post_id, .image_index] | @tsv' '${failed}' |
       sort -u > '${targets}.tmp';
     mv -f '${targets}.tmp' '${targets}';
     target_count=\$(wc -l < '${targets}');
     test \"\${target_count}\" -gt 0;
     before_failed=\$(wc -l < '${failed}');
     before_success=\$(wc -l < '${success}');
     cp -p '${metadata}' \
       '${ROOT}/state/${name}_run_metadata_before_source_outage_retry_${stamp}.json';
     mv '${exit_file}' \
       '${ROOT}/state/${name}_exit_before_source_outage_retry_${stamp}.code';
     jq -n --arg node '${node}' --arg stamp '${stamp}' \
       --arg targets '${targets}' \
       --argjson target_count \"\${target_count}\" \
       --argjson before_failed \"\${before_failed}\" \
       --argjson before_success \"\${before_success}\" \
       '{
         schema_version: 1,
         node: \$node,
         retry_reason: \"source domain timeout and HTTP 404 outage\",
         prepared_at: \$stamp,
         targets_path: \$targets,
         target_count: \$target_count,
         before_failed_rows: \$before_failed,
         before_success_rows: \$before_success
       }' > '${plan}.tmp';
     mv -f '${plan}.tmp' '${plan}'"
}

start_retry_node() {
  local node=$1
  local window="${PHASE}_${node}_${GENERATION}"
  node_exec "${node}" \
    "set -e;
     if tmux list-windows -t cut -F '#{window_name}' |
       grep -Fxq '${window}'; then
       tmux kill-window -t 'cut:${window}';
     fi;
     tmux new-window -d -t cut -n '${window}' \
       '${ROOT}/bin/supervise_shard.sh ${PHASE} ${node}'"
}

audit_retry_node() {
  local node=$1
  local name="${PHASE}_${node}_${GENERATION}"
  local failed="${ROOT}/logs/${name}_failed.jsonl"
  local success="${ROOT}/logs/${name}_success.jsonl"
  local plan="${ROOT}/state/${name}_source_outage_retry_plan.json"
  local targets="${ROOT}/state/${name}_source_outage_retry_targets.tsv"
  local audit="${ROOT}/state/${name}_source_outage_retry_audit.json"

  node_exec "${node}" \
    "set -e;
     before_failed=\$(jq -r '.before_failed_rows' '${plan}');
     before_success=\$(jq -r '.before_success_rows' '${plan}');
     target_count=\$(jq -r '.target_count' '${plan}');
     new_failed='${ROOT}/state/${name}_source_outage_retry_new_failed.jsonl';
     new_success_ids='${ROOT}/state/${name}_source_outage_retry_new_success.tsv';
     tail -n +\$((before_failed + 1)) '${failed}' > \"\${new_failed}.tmp\";
     mv -f \"\${new_failed}.tmp\" \"\${new_failed}\";
     tail -n +\$((before_success + 1)) '${success}' |
       jq -r '[.post_id, .image_index] | @tsv' |
       sort -u > \"\${new_success_ids}.tmp\";
     mv -f \"\${new_success_ids}.tmp\" \"\${new_success_ids}\";
     unexpected=\$({
       jq -r '.stage' \"\${new_failed}\" |
         grep -Ev '^image_routes$' || true;
     } | wc -l);
     missing=\$(comm -23 '${targets}' \"\${new_success_ids}\" | wc -l);
     now=\$(date -u +%Y-%m-%dT%H:%M:%SZ);
     jq -n --arg node '${node}' --arg checked_at \"\${now}\" \
       --argjson target_count \"\${target_count}\" \
       --argjson unexpected_new_failures \"\${unexpected}\" \
       --argjson missing_target_successes \"\${missing}\" \
       '{
         schema_version: 1,
         node: \$node,
         checked_at: \$checked_at,
         target_count: \$target_count,
         unexpected_new_failures: \$unexpected_new_failures,
         missing_target_successes: \$missing_target_successes,
         safe: (
           \$unexpected_new_failures == 0 and
           \$missing_target_successes == 0
         )
       }' > '${audit}.tmp';
     mv -f '${audit}.tmp' '${audit}';
     jq -e '.safe == true' '${audit}' >/dev/null;
     jq -c . '${audit}'"
}

log "recovery watcher start"
write_state running wait_current_run \
  "coordinator paused; waiting for current split3 run"

tmux kill-window -t cut:coordinator 2>/dev/null || true
wait_for_nodes_to_finish "${ALL_NODES[@]}"
validate_safe_exit_codes "${ALL_NODES[@]}"
log "current split3 run finished with safe process exit codes"

write_state running wait_source_restore \
  "waiting for affected source domain to return HTTP 200/206"
wait_for_source_restore
log "source probe stable; preparing retry"

write_state running prepare_retry "preparing source-outage retry attempts"
for node in "${AFFECTED_NODES[@]}"; do
  prepare_retry_node "${node}"
  log "retry prepared: ${node}"
done

write_state running retry "retrying affected shards from preserved state"
for node in "${AFFECTED_NODES[@]}"; do
  start_retry_node "${node}"
  log "retry started: ${node}"
done

wait_for_nodes_to_finish "${AFFECTED_NODES[@]}"
validate_safe_exit_codes "${AFFECTED_NODES[@]}"

write_state running audit_retry "auditing retry result"
for node in "${AFFECTED_NODES[@]}"; do
  audit_retry_node "${node}" | tee -a "${RECOVERY_LOG}"
done

write_state complete resume_coordinator \
  "all source-outage targets succeeded; resuming coordinator"
log "retry audit safe; resuming coordinator"
"${ROOT}/bin/launch_four_node_coordinator.sh" >> "${RECOVERY_LOG}" 2>&1
log "recovery complete"
