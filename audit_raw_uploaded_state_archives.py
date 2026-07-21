#!/usr/bin/env python3
"""Recheck derived uploaded-state evidence against the returned node archives."""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import tarfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import zstandard


REPO = Path(__file__).resolve().parent


@dataclass(frozen=True)
class SplitSpec:
    split: str
    phase: str
    handoff: Path
    evidence: Path


SPECS = (
    SplitSpec(
        "split1",
        "split_1_first_batch_hits",
        REPO / "output" / "split1_execution_handoff_20260720T0850Z",
        REPO
        / "output"
        / "split1_delivery_build_20260720"
        / "work"
        / "split1_uploaded_state_evidence.parquet",
    ),
    SplitSpec(
        "split2",
        "split_2_multilingual_pornstars",
        REPO / "output" / "split2_execution_handoff_20260720T1240Z",
        REPO
        / "output"
        / "split2_delivery_build_20260720"
        / "work"
        / "split2_uploaded_state_evidence.parquet",
    ),
    SplitSpec(
        "split3",
        "split_3_remaining",
        REPO / "output" / "split3_execution_handoff_20260720T1643Z",
        REPO
        / "output"
        / "split3_delivery_build_20260720"
        / "work"
        / "split3_uploaded_state_evidence.parquet",
    ),
)


def sql_string(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def extract_uploaded_state(archive: Path, target: Path) -> tuple[str, int, str]:
    expected_suffix = "_uploaded_state.jsonl"
    digest = hashlib.sha256()
    line_count = 0
    member_name = ""
    with (
        archive.open("rb") as compressed,
        zstandard.ZstdDecompressor().stream_reader(compressed) as reader,
        tarfile.open(fileobj=reader, mode="r|") as bundle,
    ):
        for member in bundle:
            if not member.isfile() or not member.name.endswith(expected_suffix):
                continue
            source = bundle.extractfile(member)
            if source is None:
                raise RuntimeError(f"cannot extract {member.name} from {archive}")
            member_name = member.name
            with target.open("wb") as output:
                for chunk in iter(lambda: source.read(8 * 1024 * 1024), b""):
                    output.write(chunk)
                    digest.update(chunk)
                    line_count += chunk.count(b"\n")
            break
    if not member_name:
        raise RuntimeError(f"uploaded state not found in {archive}")
    return member_name, line_count, digest.hexdigest()


def compare_state(
    connection: duckdb.DuckDBPyConnection,
    raw_path: Path,
    evidence_path: Path,
    node: str,
) -> dict[str, int]:
    raw_sql = f"""
        SELECT post_id::VARCHAR AS post_id,
               image_index::INTEGER AS image_index,
               upload_key::VARCHAR AS cut_key,
               r2_bucket::VARCHAR AS r2_bucket
        FROM read_json_auto(
            {sql_string(raw_path)}, format='newline_delimited',
            maximum_object_size=16777216
        )
    """
    evidence_sql = f"""
        SELECT post_id::VARCHAR AS post_id,
               image_index::INTEGER AS image_index,
               cut_key::VARCHAR AS cut_key
        FROM read_parquet({sql_string(evidence_path)})
        WHERE node = {sql_string(node)}
    """
    row = connection.execute(
        f"""
        WITH raw_state AS ({raw_sql}), evidence AS ({evidence_sql})
        SELECT
            (SELECT count(*) FROM raw_state) AS raw_rows,
            (SELECT count(DISTINCT (post_id, image_index, cut_key))
             FROM raw_state) AS raw_unique_rows,
            (SELECT count(*) FROM evidence) AS evidence_rows,
            (SELECT count(DISTINCT (post_id, image_index, cut_key))
             FROM evidence) AS evidence_unique_rows,
            (SELECT count(*) FROM raw_state
             WHERE cut_key <> 'cut/' || post_id || '/' ||
                   image_index::VARCHAR || '.webp') AS invalid_raw_keys,
            (SELECT count(*) FROM raw_state
             WHERE r2_bucket <> 'pornpics-cropped-v1') AS invalid_raw_buckets,
            (SELECT count(*) FROM raw_state r ANTI JOIN evidence e
             USING (post_id, image_index, cut_key)) AS raw_not_evidence,
            (SELECT count(*) FROM evidence e ANTI JOIN raw_state r
             USING (post_id, image_index, cut_key)) AS evidence_not_raw
        """
    ).fetchone()
    names = [description[0] for description in connection.description]
    return {name: int(value) for name, value in zip(names, row, strict=True)}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--output",
        type=Path,
        default=REPO
        / "output"
        / "split_delivery_authoritative_audit_20260721"
        / "raw_uploaded_state_recheck.json",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    output = args.output.resolve()
    if output.exists():
        raise FileExistsError(f"refusing to overwrite {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    temp_root = output.parent / "raw_state_temp"
    temp_root.mkdir(exist_ok=False)
    connection = duckdb.connect()
    connection.execute("SET threads=8")
    results: list[dict[str, object]] = []
    try:
        for spec in SPECS:
            for manifest_path in sorted(
                spec.handoff.glob("*_complete.manifest.json")
            ):
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                node = str(manifest["node"])
                archive = spec.handoff / manifest["archive"]["file"]
                actual_archive_sha = sha256_file(archive)
                expected_archive_sha = str(manifest["archive"]["sha256"])
                temp_path = temp_root / f"{spec.split}_{node}_uploaded_state.jsonl"
                member_name, line_count, state_sha = extract_uploaded_state(
                    archive, temp_path
                )
                checks = compare_state(connection, temp_path, spec.evidence, node)
                record: dict[str, object] = {
                    "split": spec.split,
                    "phase": spec.phase,
                    "node": node,
                    "archive": archive.name,
                    "archive_sha256_matches_manifest": actual_archive_sha
                    == expected_archive_sha,
                    "uploaded_state_member": member_name,
                    "uploaded_state_sha256": state_sha,
                    "stream_line_count": line_count,
                    "manifest_uploaded_state_rows": int(
                        manifest["rows"]["uploaded_state"]
                    ),
                    **checks,
                }
                record["passed"] = (
                    record["archive_sha256_matches_manifest"]
                    and line_count == record["manifest_uploaded_state_rows"]
                    and checks["raw_rows"] == line_count
                    and checks["raw_rows"] == checks["raw_unique_rows"]
                    and checks["evidence_rows"] == checks["evidence_unique_rows"]
                    and checks["invalid_raw_keys"] == 0
                    and checks["invalid_raw_buckets"] == 0
                    and checks["raw_not_evidence"] == 0
                    and checks["evidence_not_raw"] == 0
                )
                results.append(record)
                temp_path.unlink()
    finally:
        connection.close()
        if temp_root.exists() and not any(temp_root.iterdir()):
            temp_root.rmdir()
    payload = {
        "generated_at_utc": datetime.now(UTC).isoformat(),
        "status": "passed" if all(row["passed"] for row in results) else "failed",
        "archives_checked": len(results),
        "total_raw_rows": sum(int(row["raw_rows"]) for row in results),
        "results": results,
    }
    temp_output = output.with_suffix(output.suffix + ".tmp")
    temp_output.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    shutil.move(temp_output, output)
    print(output)
    return 0 if payload["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
