#!/usr/bin/env python3
"""Finalize and independently audit a completed PornPics R2 clone."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from r2_clone_pipeline import (
    CUT_KEY_RE,
    R2Credentials,
    build_destination_id,
    create_r2_client,
    load_r2_credentials,
)


SUCCESS_STATUSES = ("verified", "skipped_existing")
FINAL_SCHEMA = pa.schema(
    [
        ("destination_id", pa.string()),
        ("destination_bucket", pa.string()),
        ("destination_key", pa.string()),
        ("run_id", pa.string()),
        ("post_id", pa.string()),
        ("image_index", pa.int64()),
        ("image_name", pa.string()),
        ("source_key", pa.string()),
        ("source_url", pa.string()),
        ("r2_base_url", pa.string()),
        ("r2_url", pa.string()),
        ("r2_sha256", pa.string()),
        ("content_md5", pa.string()),
        ("expected_bytes", pa.int64()),
        ("downloaded_bytes", pa.int64()),
        ("uploaded_bytes", pa.int64()),
        ("status", pa.string()),
        ("etag", pa.string()),
        ("version_id", pa.string()),
        ("get_attempts", pa.int64()),
        ("put_attempts", pa.int64()),
        ("head_attempts", pa.int64()),
        ("started_at", pa.string()),
        ("completed_at", pa.string()),
        ("error", pa.string()),
        ("source_size_mismatch", pa.bool_()),
    ]
)
FINAL_COLUMNS = tuple(FINAL_SCHEMA.names)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(8 * 1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def state_snapshot(
    connection: sqlite3.Connection,
    *,
    run_id: str,
    expected_rows: int,
    expected_bucket: str,
) -> dict[str, Any]:
    run_row = connection.execute(
        "SELECT * FROM runs WHERE run_id = ?", (run_id,)
    ).fetchone()
    if run_row is None:
        raise ValueError(f"run not found: {run_id!r}")
    run = dict(run_row)
    if (
        run["status"] != "complete"
        or int(run["planned_objects"]) != int(expected_rows)
        or run["destination_bucket"] != expected_bucket
    ):
        raise ValueError("run is not complete or does not match final contract")

    destination_id = str(run["destination_id"])
    status_counts = {
        str(row["status"]): int(row["count"])
        for row in connection.execute(
            """
            SELECT status, COUNT(*) AS count
            FROM objects
            WHERE destination_id = ?
            GROUP BY status
            """,
            (destination_id,),
        ).fetchall()
    }
    totals = connection.execute(
        """
        SELECT
            COUNT(*) AS object_count,
            COALESCE(SUM(downloaded_bytes), 0) AS downloaded_bytes_total,
            SUM(CASE WHEN source_size_mismatch = 1 THEN 1 ELSE 0 END)
                AS source_size_mismatch_count,
            SUM(CASE WHEN r2_base_url IS NULL OR r2_base_url = ''
                          OR r2_url IS NULL OR r2_url = ''
                          OR r2_sha256 IS NULL OR length(r2_sha256) != 64
                     THEN 1 ELSE 0 END) AS missing_audit_fields,
            SUM(CASE WHEN destination_bucket != ?
                          OR source_key != destination_key
                          OR source_url != ? || destination_key
                          OR r2_url != r2_base_url || destination_key
                     THEN 1 ELSE 0 END) AS mapping_mismatches
        FROM objects
        WHERE destination_id = ?
        """,
        (expected_bucket, str(run["source_base_url"]), destination_id),
    ).fetchone()
    assert totals is not None
    object_count = int(totals["object_count"])
    success_count = sum(status_counts.get(status, 0) for status in SUCCESS_STATUSES)
    failure_count = object_count - success_count
    if (
        object_count != int(expected_rows)
        or success_count != int(expected_rows)
        or failure_count != 0
        or int(totals["missing_audit_fields"] or 0) != 0
        or int(totals["mapping_mismatches"] or 0) != 0
    ):
        raise ValueError("object state is incomplete or violates the final contract")

    return {
        "run": run,
        "object_count": object_count,
        "status_counts": status_counts,
        "failure_count": failure_count,
        "downloaded_bytes_total": int(totals["downloaded_bytes_total"]),
        "source_size_mismatch_count": int(
            totals["source_size_mismatch_count"] or 0
        ),
        "missing_audit_fields": int(totals["missing_audit_fields"] or 0),
        "mapping_mismatches": int(totals["mapping_mismatches"] or 0),
    }


def validate_destination_identity(
    snapshot: Mapping[str, Any], credentials: R2Credentials
) -> str:
    run = snapshot.get("run")
    if not isinstance(run, Mapping):
        raise ValueError("state snapshot omitted run identity")
    actual_destination_id = build_destination_id(
        credentials.endpoint,
        credentials.account_id,
        credentials.bucket,
    )
    if (
        actual_destination_id != str(run.get("destination_id", ""))
        or credentials.endpoint.rstrip("/")
        != str(run.get("destination_endpoint", "")).rstrip("/")
        or credentials.bucket != str(run.get("destination_bucket", ""))
    ):
        raise ValueError("R2 destination identity does not match completed run")
    return actual_destination_id


def export_final_manifest(
    connection: sqlite3.Connection,
    *,
    destination_id: str,
    output_path: Path,
    batch_size: int = 100_000,
) -> dict[str, Any]:
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_name(output_path.name + f".tmp.{os.getpid()}")
    if temp_path.exists():
        temp_path.unlink()
    query = f"""
        SELECT {','.join(FINAL_COLUMNS)}
        FROM objects
        WHERE destination_id = ?
        ORDER BY destination_key
    """
    cursor = connection.execute(query, (destination_id,))
    writer = pq.ParquetWriter(temp_path, FINAL_SCHEMA, compression="zstd")
    rows = 0
    try:
        while True:
            batch = cursor.fetchmany(batch_size)
            if not batch:
                break
            records = []
            for row in batch:
                record = dict(row)
                record["source_size_mismatch"] = bool(
                    record["source_size_mismatch"]
                )
                key = str(record["destination_key"])
                if CUT_KEY_RE.fullmatch(key) is None:
                    raise ValueError(f"invalid destination key in final state: {key!r}")
                records.append(record)
            writer.write_table(pa.Table.from_pylist(records, schema=FINAL_SCHEMA))
            rows += len(records)
    finally:
        writer.close()
    temp_path.replace(output_path)
    return {
        "path": str(output_path.resolve()),
        "rows": rows,
        "size_bytes": output_path.stat().st_size,
        "sha256": sha256_file(output_path),
        "columns": FINAL_COLUMNS,
    }


def audit_r2_listing(
    r2_client: Any,
    connection: sqlite3.Connection,
    *,
    bucket: str,
    destination_id: str,
    expected_count: int,
    expected_bytes: int,
    sample_size: int = 20,
    rng: Optional[random.Random] = None,
    list_retries: int = 4,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if sample_size <= 0:
        raise ValueError("sample_size must be positive")
    if list_retries < 0:
        raise ValueError("list_retries cannot be negative")
    generator = rng or random.Random(20260716)
    count = 0
    total_bytes = 0
    invalid_key_count = 0
    sample_keys: list[str] = []
    continuation_token: Optional[str] = None
    seen_tokens: set[str] = set()
    pages = 0
    expected_cursor = connection.execute(
        """
        SELECT destination_key, downloaded_bytes
        FROM objects
        WHERE destination_id = ?
        ORDER BY destination_key COLLATE BINARY
        """,
        (destination_id,),
    )
    while True:
        request: dict[str, Any] = {
            "Bucket": bucket,
            "Prefix": "cut/",
            "MaxKeys": 1000,
        }
        if continuation_token:
            request["ContinuationToken"] = continuation_token
        response: Optional[Mapping[str, Any]] = None
        for attempt in range(list_retries + 1):
            try:
                response = r2_client.list_objects_v2(**request)
                break
            except Exception:
                if attempt >= list_retries:
                    raise
                sleep(float(2**attempt))
        assert response is not None
        pages += 1
        for item in response.get("Contents") or []:
            key = str(item["Key"])
            size = int(item["Size"])
            expected_item = expected_cursor.fetchone()
            if (
                expected_item is None
                or key != str(expected_item["destination_key"])
                or size != int(expected_item["downloaded_bytes"])
            ):
                raise ValueError("R2 key+size inventory does not match completed state")
            count += 1
            total_bytes += size
            invalid_key_count += int(CUT_KEY_RE.fullmatch(key) is None)
            if len(sample_keys) < sample_size:
                sample_keys.append(key)
            else:
                index = generator.randrange(count)
                if index < sample_size:
                    sample_keys[index] = key
        if not response.get("IsTruncated"):
            break
        next_token = str(response.get("NextContinuationToken") or "")
        if not next_token:
            raise ValueError("truncated R2 listing omitted continuation token")
        if next_token == continuation_token or next_token in seen_tokens:
            raise ValueError("R2 listing repeated a continuation token")
        seen_tokens.add(next_token)
        continuation_token = next_token

    if expected_cursor.fetchone() is not None:
        raise ValueError("R2 key+size inventory ended before completed state")

    if (
        count != int(expected_count)
        or total_bytes != int(expected_bytes)
        or invalid_key_count != 0
    ):
        raise ValueError("R2 listing does not match completed object state")
    return {
        "bucket": bucket,
        "prefix": "cut/",
        "pages": pages,
        "object_count": count,
        "total_bytes": total_bytes,
        "invalid_key_count": invalid_key_count,
        "key_size_inventory_matches": True,
        "sample_keys": sorted(sample_keys),
    }


def verify_r2_samples(
    r2_client: Any,
    connection: sqlite3.Connection,
    *,
    bucket: str,
    destination_id: str,
    keys: list[str],
) -> list[dict[str, Any]]:
    verified: list[dict[str, Any]] = []
    for key in keys:
        row = connection.execute(
            """
            SELECT destination_key, r2_url, r2_sha256, expected_bytes,
                   downloaded_bytes, status, source_size_mismatch
            FROM objects
            WHERE destination_id = ? AND destination_key = ?
            """,
            (destination_id, key),
        ).fetchone()
        if row is None or row["status"] not in SUCCESS_STATUSES:
            raise ValueError(f"sample key missing from completed state: {key!r}")
        response: Mapping[str, Any] = r2_client.get_object(Bucket=bucket, Key=key)
        body = response["Body"]
        try:
            payload = body.read()
        finally:
            close = getattr(body, "close", None)
            if callable(close):
                close()
        actual_sha256 = hashlib.sha256(payload).hexdigest()
        metadata = {
            str(name).lower(): str(value)
            for name, value in (response.get("Metadata") or {}).items()
        }
        sha256_matches = actual_sha256 == row["r2_sha256"]
        length_matches = len(payload) == int(row["downloaded_bytes"])
        webp_magic = (
            len(payload) >= 12
            and payload[:4] == b"RIFF"
            and payload[8:12] == b"WEBP"
        )
        metadata_sha256_matches = metadata.get("sha256") == row["r2_sha256"]
        if not (
            sha256_matches
            and length_matches
            and webp_magic
            and metadata_sha256_matches
        ):
            raise ValueError(f"authenticated R2 sample verification failed: {key!r}")
        verified.append(
            {
                "destination_key": key,
                "r2_url": row["r2_url"],
                "r2_sha256": row["r2_sha256"],
                "expected_bytes": int(row["expected_bytes"]),
                "target_bytes": len(payload),
                "source_size_mismatch": bool(row["source_size_mismatch"]),
                "sha256_matches": sha256_matches,
                "length_matches": length_matches,
                "webp_magic": webp_magic,
                "metadata_sha256_matches": metadata_sha256_matches,
            }
        )
    return verified


def write_json_atomic(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_name(path.name + f".tmp.{os.getpid()}")
    temp_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    temp_path.replace(path)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-db", type=Path, required=True)
    parser.add_argument("--env-file", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--expected-bucket", required=True)
    parser.add_argument("--expected-rows", type=int, required=True)
    parser.add_argument("--output-parquet", type=Path, required=True)
    parser.add_argument("--output-json", type=Path, required=True)
    parser.add_argument("--sample-size", type=int, default=20)
    return parser


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    connection = sqlite3.connect(f"file:{args.state_db}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        snapshot = state_snapshot(
            connection,
            run_id=args.run_id,
            expected_rows=args.expected_rows,
            expected_bucket=args.expected_bucket,
        )
        credentials = load_r2_credentials(
            args.env_file,
            expected_bucket=args.expected_bucket,
        )
        destination_id = validate_destination_identity(snapshot, credentials)
        exported = export_final_manifest(
            connection,
            destination_id=destination_id,
            output_path=args.output_parquet,
        )
        if int(exported["rows"]) != int(args.expected_rows):
            raise ValueError("final Parquet row count mismatch")
        r2_client = create_r2_client(credentials, max_pool_connections=16)
        listing = audit_r2_listing(
            r2_client,
            connection,
            bucket=credentials.bucket,
            destination_id=destination_id,
            expected_count=args.expected_rows,
            expected_bytes=int(snapshot["downloaded_bytes_total"]),
            sample_size=args.sample_size,
        )
        samples = verify_r2_samples(
            r2_client,
            connection,
            bucket=credentials.bucket,
            destination_id=destination_id,
            keys=list(listing["sample_keys"]),
        )
        audit = {
            "status": "complete",
            "completed_at": utc_now(),
            "state": snapshot,
            "export": exported,
            "r2_listing": listing,
            "r2_samples": samples,
        }
        write_json_atomic(args.output_json, audit)
        print(json.dumps(audit, ensure_ascii=False, indent=2), flush=True)
        return 0
    except Exception as exc:
        failure = {
            "status": "failed",
            "completed_at": utc_now(),
            "error": str(exc),
        }
        write_json_atomic(args.output_json, failure)
        raise
    finally:
        connection.close()


if __name__ == "__main__":
    raise SystemExit(main())
