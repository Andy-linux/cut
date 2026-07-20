#!/usr/bin/env bash
set -euo pipefail

NODE=${1:?node required}
ROOT=${ROOT:-/opt/gallery-cut-700w}
PHASE=split_2_multilingual_media_items
NAME="${PHASE}_${NODE}_v2"
HANDOFF="${ROOT}/handoff/split2"
ARCHIVE="${HANDOFF}/${NAME}_complete.tar.zst"
MANIFEST="${HANDOFF}/${NAME}_complete.manifest.json"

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

if pgrep -af \
  "post_crop_pipeline.py.*four_node_shards_v2/${PHASE}/${NODE}/" \
  | grep -v pgrep >/dev/null
then
  echo "split2 process is still running for ${NODE}" >&2
  exit 75
fi

for required in \
  "${state}" "${success}" "${failed}" "${crop}" "${run_log}" \
  "${metadata}" "${exit_file}" "${input_dir}/watermark_detection.csv" \
  "${input_dir}/post_ids.txt" "${shard_manifest}"
do
  if [[ ! -f "${required}" ]]; then
    echo "required handoff source missing: ${required}" >&2
    exit 66
  fi
done

exit_code=$(tr -d '[:space:]' < "${exit_file}")
if [[ "${exit_code}" != 0 && "${exit_code}" != 2 ]]; then
  echo "unsafe split2 exit code: ${exit_code}" >&2
  exit 65
fi

jq -e \
  --arg commit "${EXPECTED_COMMIT}" \
  --arg manifest_sha "${EXPECTED_COMPLETED_SHA}" \
  --argjson manifest_rows "${EXPECTED_COMPLETED_ROWS}" \
  '
    .code_commit == $commit
    and .target.bucket == "gallery-cropped-v1"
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
  echo "unrecognized split2 failure stages: ${other_unexpected_failures}" >&2
  exit 65
fi

retry_audit="${ROOT}/state/${NAME}_http520_retry_audit.json"
retry_target_count=0
retry_safe=false
retry_new_unexpected=0
retry_missing_successes=0

if [[ "${download_failures}" -gt 0 || "${sample_policy_failures}" -gt 0 ]]; then
  for required in \
    "${retry_audit}" \
    "${ROOT}/state/${NAME}_http520_retry_plan.json" \
    "${ROOT}/state/${NAME}_http520_retry_targets.tsv" \
    "${ROOT}/state/${NAME}_http520_retry_new_failed.jsonl" \
    "${ROOT}/state/${NAME}_http520_retry_new_success.tsv"
  do
    if [[ ! -f "${required}" ]]; then
      echo "required retry evidence missing: ${required}" >&2
      exit 66
    fi
  done

  retry_target_count=$(jq -r '.target_count' "${retry_audit}")
  retry_new_unexpected=$(jq -r '.unexpected_new_failures' "${retry_audit}")
  retry_missing_successes=$(jq -r '.missing_target_successes' "${retry_audit}")
  retry_safe=$(jq -r '.safe' "${retry_audit}")
  target_rows=$(wc -l < "${ROOT}/state/${NAME}_http520_retry_targets.tsv")
  retry_success_rows=$(
    wc -l < "${ROOT}/state/${NAME}_http520_retry_new_success.tsv"
  )
  missing_targets_in_success_tsv=$(
    comm -23 \
      <(sort -u "${ROOT}/state/${NAME}_http520_retry_targets.tsv") \
      <(sort -u "${ROOT}/state/${NAME}_http520_retry_new_success.tsv") \
      | wc -l
  )
  retry_new_bad_stages=$(
    {
      jq -r '.stage' \
        "${ROOT}/state/${NAME}_http520_retry_new_failed.jsonl" \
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
    || "${missing_targets_in_success_tsv}" -ne 0 ]]
  then
    echo "split2 retry audit is not safe for ${NODE}" >&2
    exit 65
  fi
fi

if [[ "${VALIDATE_ONLY:-0}" == 1 ]]; then
  printf \
    'validated node=%s state=%s download_failures=%s sample_policy_failures=%s retry_safe=%s\n' \
    "${NODE}" "${state_rows}" "${download_failures}" \
    "${sample_policy_failures}" "${retry_safe}"
  exit 0
fi

install -d -m 700 "${HANDOFF}"
rm -f "${ARCHIVE}.tmp" "${MANIFEST}.tmp"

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

shopt -s nullglob
for extra in \
  "${ROOT}/state/${NAME}_run_metadata_before_http520_retry_"*.json \
  "${ROOT}/state/${NAME}_exit_before_http520_retry_"*.code \
  "${ROOT}/state/${NAME}_http520_retry_"*.json \
  "${ROOT}/state/${NAME}_http520_retry_"*.jsonl \
  "${ROOT}/state/${NAME}_http520_retry_"*.tsv
do
  paths+=("${extra#"${ROOT}/"}")
done
shopt -u nullglob

if [[ "${NODE}" == node32 ]]; then
  for extra in \
    "${ROOT}/state/split2_http520_retry.json" \
    "${ROOT}/logs/split2_http520_retry.log" \
    "${ROOT}/bin/recover_split2_http520.sh"
  do
    if [[ -f "${extra}" ]]; then
      paths+=("${extra#"${ROOT}/"}")
    fi
  done
fi

(
  cd "${ROOT}"
  ZSTD_CLEVEL=1 ZSTD_NBTHREADS=1 \
    nice -n 19 ionice -c 3 tar --zstd -cf "${ARCHIVE}.tmp" "${paths[@]}"
)
mv -f "${ARCHIVE}.tmp" "${ARCHIVE}"

zstd -q -t "${ARCHIVE}"
tar --zstd -tf "${ARCHIVE}" >/dev/null

archive_sha=$(sha256sum "${ARCHIVE}" | awk '{print $1}')
archive_bytes=$(stat -c '%s' "${ARCHIVE}")
checked_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
code_commit=$(git -C "${ROOT}/app" rev-parse HEAD)
failed_rows=$(wc -l < "${failed}")
crop_rows=$(wc -l < "${crop}")
post_rows=$(wc -l < "${input_dir}/post_ids.txt")
detection_rows=$(wc -l < "${input_dir}/watermark_detection.csv")
failure_stages=$(jq -s 'group_by(.stage) | map({key: .[0].stage, value: length}) | from_entries' "${failed}")
recovered_failure_rows=$((download_failures + sample_policy_failures))

jq -n \
  --arg checked_at "${checked_at}" \
  --arg node "${NODE}" \
  --arg phase "${PHASE}" \
  --arg generation v2 \
  --arg code_commit "${code_commit}" \
  --arg archive "$(basename "${ARCHIVE}")" \
  --arg archive_sha256 "${archive_sha}" \
  --argjson archive_bytes "${archive_bytes}" \
  --argjson exit_code "${exit_code}" \
  --argjson state_rows "${state_rows}" \
  --argjson success_rows "${success_rows}" \
  --argjson failed_rows "${failed_rows}" \
  --argjson crop_rows "${crop_rows}" \
  --argjson post_rows "${post_rows}" \
  --argjson detection_rows "${detection_rows}" \
  --argjson failure_stages "${failure_stages}" \
  --argjson recovered_failure_rows "${recovered_failure_rows}" \
  --argjson retry_target_count "${retry_target_count}" \
  --argjson retry_new_unexpected "${retry_new_unexpected}" \
  --argjson retry_missing_successes "${retry_missing_successes}" \
  --argjson retry_safe "${retry_safe}" \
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
      recovered_failure_rows: $recovered_failure_rows,
      unresolved_unexpected_failures: 0
    },
    retry_audit: {
      target_count: $retry_target_count,
      unexpected_new_failures: $retry_new_unexpected,
      missing_target_successes: $retry_missing_successes,
      safe: $retry_safe
    },
    archive: {
      file: $archive,
      bytes: $archive_bytes,
      sha256: $archive_sha256,
      zstd_test_passed: true,
      tar_list_passed: true
    }
  }' > "${MANIFEST}.tmp"
mv -f "${MANIFEST}.tmp" "${MANIFEST}"

jq -c . "${MANIFEST}"
