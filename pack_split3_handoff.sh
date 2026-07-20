#!/usr/bin/env bash
set -euo pipefail

NODE=${1:?node required}
ROOT=${ROOT:-/opt/pornpics-cut-700w}
PHASE=split_3_remaining
NAME="${PHASE}_${NODE}_v2"
HANDOFF="${ROOT}/handoff/split3"
ARCHIVE="${HANDOFF}/${NAME}_complete.tar.zst"
MANIFEST="${HANDOFF}/${NAME}_complete.manifest.json"
LIST_ARCHIVE="${HANDOFF}/${NAME}_lists.tar.gz"
AUDIT_ARCHIVE="${HANDOFF}/${NAME}_audit.tar.gz"

EXPECTED_COMMIT=a392108d1eef9e1729571f84c0a5b39ed1a7a456
EXPECTED_COMPLETED_ROWS=7234690
EXPECTED_COMPLETED_SHA=494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208

state="${ROOT}/state/${NAME}_uploaded_state.jsonl"
success="${ROOT}/logs/${NAME}_success.jsonl"
failed="${ROOT}/logs/${NAME}_failed.jsonl"
crop="${ROOT}/logs/${NAME}_crop.jsonl"
run_log="${ROOT}/logs/${NAME}_run.log"
metadata="${ROOT}/state/${NAME}_run_metadata.json"
exit_file="${ROOT}/state/${NAME}_exit.code"
input_dir="${ROOT}/input/four_node_shards_v2/${PHASE}/${NODE}"
shard_manifest="${ROOT}/input/four_node_shards_v2/${PHASE}/manifest.json"
retry_audit="${ROOT}/state/${NAME}_source_outage_retry_audit.json"
retry_plan="${ROOT}/state/${NAME}_source_outage_retry_plan.json"
retry_targets="${ROOT}/state/${NAME}_source_outage_retry_targets.tsv"
retry_new_failed="${ROOT}/state/${NAME}_source_outage_retry_new_failed.jsonl"
retry_new_success="${ROOT}/state/${NAME}_source_outage_retry_new_success.tsv"

if pgrep -af \
  "post_crop_pipeline.py.*four_node_shards_v2/${PHASE}/${NODE}/" \
  | grep -v pgrep >/dev/null
then
  echo "split3 process is still running for ${NODE}" >&2
  exit 75
fi

for required in \
  "${state}" "${success}" "${failed}" "${crop}" "${run_log}" \
  "${metadata}" "${exit_file}" "${input_dir}/watermark_detection.csv" \
  "${input_dir}/post_ids.txt" "${shard_manifest}" "${retry_audit}" \
  "${retry_plan}" "${retry_targets}" "${retry_new_failed}" \
  "${retry_new_success}"
do
  if [[ ! -f "${required}" ]]; then
    echo "required split3 handoff source missing: ${required}" >&2
    exit 66
  fi
done

exit_code=$(tr -d '[:space:]' < "${exit_file}")
if [[ "${exit_code}" != 0 && "${exit_code}" != 2 ]]; then
  echo "unsafe split3 exit code: ${exit_code}" >&2
  exit 65
fi

jq -e \
  --arg commit "${EXPECTED_COMMIT}" \
  --arg manifest_sha "${EXPECTED_COMPLETED_SHA}" \
  --argjson manifest_rows "${EXPECTED_COMPLETED_ROWS}" \
  '
    .code_commit == $commit
    and .target.bucket == "pornpics-cropped-v1"
    and .target.prefix == "cut"
    and .crop.policy == "cut_700w"
    and .crop.caps.top == 0.09
    and .crop.caps.bottom == 0.15
    and .crop.caps.left == 0.10
    and .crop.caps.right == 0.10
    and .crop.webp.quality == 90
    and .crop.webp.method == 0
    and .inputs.completed_manifest.rows == $manifest_rows
    and .inputs.completed_manifest.sha256 == $manifest_sha
  ' "${metadata}" >/dev/null

state_rows=$(wc -l < "${state}")
success_rows=$(wc -l < "${success}")
if [[ "${state_rows}" -ne "${success_rows}" ]]; then
  echo "state/success row mismatch: ${state_rows} != ${success_rows}" >&2
  exit 65
fi

download_failures=$(jq -r 'select(.stage == "download") | .stage' "${failed}" | wc -l)
sample_policy_failures=$(
  jq -r 'select(.stage == "sample_policy") | .stage' "${failed}" | wc -l
)
other_unexpected_failures=$(
  {
    jq -r '.stage' "${failed}" \
      | grep -Ev '^(image_routes|download|sample_policy)$' || true
  } | wc -l
)
if [[ "${other_unexpected_failures}" -ne 0 ]]; then
  echo "unrecognized split3 failure stages: ${other_unexpected_failures}" >&2
  exit 65
fi

retry_target_count=$(jq -r '.target_count' "${retry_audit}")
retry_new_unexpected=$(jq -r '.unexpected_new_failures' "${retry_audit}")
retry_missing_successes=$(jq -r '.missing_target_successes' "${retry_audit}")
retry_safe=$(jq -r '.safe' "${retry_audit}")
target_rows=$(wc -l < "${retry_targets}")
retry_success_rows=$(wc -l < "${retry_new_success}")
missing_targets_in_success=$(
  comm -23 <(sort -u "${retry_targets}") <(sort -u "${retry_new_success}") \
    | wc -l
)
retry_new_bad_stages=$(
  {
    jq -r '.stage' "${retry_new_failed}" \
      | grep -Ev '^image_routes$' || true
  } | wc -l
)

if [[ "${retry_safe}" != true \
  || "${retry_new_unexpected}" -ne 0 \
  || "${retry_missing_successes}" -ne 0 \
  || "${retry_new_bad_stages}" -ne 0 \
  || "${retry_target_count}" -ne "${download_failures}" \
  || "${target_rows}" -ne "${download_failures}" \
  || "${retry_success_rows}" -lt "${download_failures}" \
  || "${missing_targets_in_success}" -ne 0 ]]
then
  echo "split3 source-outage retry audit is not safe for ${NODE}" >&2
  exit 65
fi

if [[ "${VALIDATE_ONLY:-0}" == 1 ]]; then
  printf \
    'validated node=%s state=%s download=%s sample_policy=%s retry_success=%s\n' \
    "${NODE}" "${state_rows}" "${download_failures}" \
    "${sample_policy_failures}" "${retry_success_rows}"
  exit 0
fi

install -d -m 700 "${HANDOFF}"
rm -f \
  "${ARCHIVE}.tmp" "${MANIFEST}.tmp" \
  "${LIST_ARCHIVE}.tmp" "${AUDIT_ARCHIVE}.tmp"

paths=(
  "input/four_node_shards_v2/${PHASE}/${NODE}"
  "input/four_node_shards_v2/${PHASE}/manifest.json"
  "state/${NAME}_uploaded_state.jsonl"
  "state/${NAME}_run_metadata.json"
  "state/${NAME}_exit.code"
  "state/${NAME}.lock"
  "logs/${NAME}_success.jsonl"
  "logs/${NAME}_failed.jsonl"
  "logs/${NAME}_crop.jsonl"
  "logs/${NAME}_run.log"
)

audit_paths=(
  "state/${NAME}_run_metadata.json"
  "state/${NAME}_exit.code"
  "logs/${NAME}_failed.jsonl"
  "logs/${NAME}_run.log"
)

shopt -s nullglob
for extra in \
  "${ROOT}/state/${NAME}_run_metadata_before_source_outage_retry_"*.json \
  "${ROOT}/state/${NAME}_exit_before_source_outage_retry_"*.code \
  "${ROOT}/state/${NAME}_source_outage_retry_"*.json \
  "${ROOT}/state/${NAME}_source_outage_retry_"*.jsonl \
  "${ROOT}/state/${NAME}_source_outage_retry_"*.tsv
do
  relative=${extra#"${ROOT}/"}
  paths+=("${relative}")
  audit_paths+=("${relative}")
done
shopt -u nullglob

if [[ "${NODE}" == node32 ]]; then
  for extra in \
    "${ROOT}/state/split3_source_outage_retry.json" \
    "${ROOT}/state/four_node_coordinator.json" \
    "${ROOT}/state/hourly_monitor_snapshot.json" \
    "${ROOT}/logs/split3_source_outage_retry.log" \
    "${ROOT}/logs/four_node_coordinator.log" \
    "${ROOT}/bin/recover_split3_source_outage.sh"
  do
    if [[ -f "${extra}" ]]; then
      relative=${extra#"${ROOT}/"}
      paths+=("${relative}")
      audit_paths+=("${relative}")
    fi
  done
fi

(
  cd "${ROOT}"
  ZSTD_CLEVEL=1 ZSTD_NBTHREADS=1 \
    nice -n 19 ionice -c 3 tar --zstd -cf "${ARCHIVE}.tmp" "${paths[@]}"
  tar -czf "${LIST_ARCHIVE}.tmp" \
    "input/four_node_shards_v2/${PHASE}/${NODE}" \
    "input/four_node_shards_v2/${PHASE}/manifest.json"
  tar -czf "${AUDIT_ARCHIVE}.tmp" "${audit_paths[@]}"
)
mv -f "${ARCHIVE}.tmp" "${ARCHIVE}"
mv -f "${LIST_ARCHIVE}.tmp" "${LIST_ARCHIVE}"
mv -f "${AUDIT_ARCHIVE}.tmp" "${AUDIT_ARCHIVE}"

zstd -q -t "${ARCHIVE}"
tar --zstd -tf "${ARCHIVE}" >/dev/null
tar -tzf "${LIST_ARCHIVE}" >/dev/null
tar -tzf "${AUDIT_ARCHIVE}" >/dev/null

archive_sha=$(sha256sum "${ARCHIVE}" | awk '{print $1}')
archive_bytes=$(stat -c '%s' "${ARCHIVE}")
list_sha=$(sha256sum "${LIST_ARCHIVE}" | awk '{print $1}')
list_bytes=$(stat -c '%s' "${LIST_ARCHIVE}")
audit_sha=$(sha256sum "${AUDIT_ARCHIVE}" | awk '{print $1}')
audit_bytes=$(stat -c '%s' "${AUDIT_ARCHIVE}")
checked_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
code_commit=$(git -C "${ROOT}/app" rev-parse HEAD)
failed_rows=$(wc -l < "${failed}")
crop_rows=$(wc -l < "${crop}")
post_rows=$(wc -l < "${input_dir}/post_ids.txt")
detection_rows=$(wc -l < "${input_dir}/watermark_detection.csv")
failure_stages=$(
  jq -s \
    'group_by(.stage) | map({key: .[0].stage, value: length}) | from_entries' \
    "${failed}"
)
retry_new_failure_stages=$(
  jq -s \
    'group_by(.stage) | map({key: .[0].stage, value: length}) | from_entries' \
    "${retry_new_failed}"
)

jq -n \
  --arg checked_at "${checked_at}" \
  --arg node "${NODE}" \
  --arg phase "${PHASE}" \
  --arg generation v2 \
  --arg code_commit "${code_commit}" \
  --arg archive "$(basename "${ARCHIVE}")" \
  --arg archive_sha256 "${archive_sha}" \
  --arg list_archive "$(basename "${LIST_ARCHIVE}")" \
  --arg list_sha256 "${list_sha}" \
  --arg audit_archive "$(basename "${AUDIT_ARCHIVE}")" \
  --arg audit_sha256 "${audit_sha}" \
  --argjson archive_bytes "${archive_bytes}" \
  --argjson list_bytes "${list_bytes}" \
  --argjson audit_bytes "${audit_bytes}" \
  --argjson exit_code "${exit_code}" \
  --argjson state_rows "${state_rows}" \
  --argjson success_rows "${success_rows}" \
  --argjson failed_rows "${failed_rows}" \
  --argjson crop_rows "${crop_rows}" \
  --argjson post_rows "${post_rows}" \
  --argjson detection_rows "${detection_rows}" \
  --argjson failure_stages "${failure_stages}" \
  --argjson download_failures "${download_failures}" \
  --argjson sample_policy_failures "${sample_policy_failures}" \
  --argjson retry_target_count "${retry_target_count}" \
  --argjson retry_success_rows "${retry_success_rows}" \
  --argjson retry_new_failure_stages "${retry_new_failure_stages}" \
  '{
    schema_version: 1,
    checked_at: $checked_at,
    node: $node,
    phase: $phase,
    generation: $generation,
    code_commit: $code_commit,
    exit_code: $exit_code,
    rows: {
      uploaded_state: $state_rows,
      success: $success_rows,
      failed: $failed_rows,
      crop: $crop_rows,
      post_ids: $post_rows,
      detection_csv: $detection_rows
    },
    failures: {
      cumulative_stages: $failure_stages,
      recovered_download_rows: $download_failures,
      derived_sample_policy_rows: $sample_policy_failures,
      unresolved_unexpected_failures: 0
    },
    retry_audit: {
      target_count: $retry_target_count,
      new_success_rows: $retry_success_rows,
      new_failure_stages: $retry_new_failure_stages,
      unexpected_new_failures: 0,
      missing_target_successes: 0,
      safe: true
    },
    archive: {
      file: $archive,
      bytes: $archive_bytes,
      sha256: $archive_sha256,
      zstd_test_passed: true,
      tar_list_passed: true
    },
    list_archive: {
      file: $list_archive,
      bytes: $list_bytes,
      sha256: $list_sha256,
      tar_test_passed: true
    },
    audit_archive: {
      file: $audit_archive,
      bytes: $audit_bytes,
      sha256: $audit_sha256,
      tar_test_passed: true
    }
  }' > "${MANIFEST}.tmp"
mv -f "${MANIFEST}.tmp" "${MANIFEST}"

sha256sum "${LIST_ARCHIVE}" > "${LIST_ARCHIVE}.sha256"
sha256sum "${AUDIT_ARCHIVE}" > "${AUDIT_ARCHIVE}.sha256"
jq -c . "${MANIFEST}"
