#!/usr/bin/env python3
"""Build the verified split1 cropped-image delivery package."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import logging
import os
import re
import tarfile
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Iterable, Iterator

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import zstandard


LOGGER = logging.getLogger("split1_cut_delivery")

DEFAULT_REPO = Path(r"F:\mikomiko\cut-codex-r2-audit")
DEFAULT_HANDOFF = (
    DEFAULT_REPO / "output" / "split1_execution_handoff_20260720T0850Z"
)
DEFAULT_INVENTORY = Path(
    r"F:\mikomiko\2.5数据收集\pornpics二次探索"
    r"\out\pornpics_full_metadata_inventory_20260715"
)
DEFAULT_FIRST_GROUP = Path(
    r"F:\mikomiko\2.5数据收集\pornpics二次探索"
    r"\out\pornpics_category_tag_cover_dataset_20260712"
    r"\第一批结果整合"
    r"\pornpics_category_tag_cover_first_batch_hits_20260716.parquet"
)
DEFAULT_ROUTES = (
    DEFAULT_REPO / "input" / "pornpics_post_image_routes_20260715.parquet"
)
DEFAULT_COMPLETED_MANIFEST = (
    DEFAULT_REPO
    / "output"
    / "split1_delivery_build_20260720"
    / "evidence"
    / "active_completed_manifest_v2.parquet"
)
DEFAULT_OUTPUT = Path(
    r"F:\mikomiko\2.5数据标注\输入名单\pornpics\split1_20260720"
)
DEFAULT_WORK = (
    DEFAULT_REPO / "output" / "split1_delivery_build_20260720" / "work"
)
DEFAULT_R2_BASE_URL = (
    "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
)
CANONICAL_LABEL_CONTRACT = (
    "来自 `post_labels.normalized_label`（即对源 `label_value` 执行 "
    "`lower(trim(label_value))`），并按 post 去重、排序的 canonical 小写标签"
)

EXPECTED_SPLIT1_POSTS = 702_847
EXPECTED_ROUTE_IMAGES = 12_711_792
EXPECTED_COMPLETE_POSTS = 702_369
EXPECTED_COMPLETE_IMAGES = 12_701_997
EXPECTED_DELIVERABLE_POSTS = 702_538
EXPECTED_DELIVERABLE_IMAGES = 12_705_312
EXPECTED_PARTIAL_POSTS_WITH_CUT = 169
EXPECTED_INCOMPLETE_POSTS = 478
EXPECTED_INCOMPLETE_IMAGES = 9_795
EXPECTED_NEW_STATE_IMAGES = 9_107_746
EXPECTED_PROTECTED_IMAGES = 3_597_566
EXPECTED_BLOCKED_IMAGES = 6_480
EXPECTED_ACTIVE_MANIFEST_ROWS = 7_234_690
EXPECTED_ACTIVE_MANIFEST_SHA256 = (
    "494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208"
)
EXPECTED_FIRST_GROUP_ROWS = 1_740_713
EXPECTED_FIRST_GROUP_POSTS = 715_293
EXPECTED_FIRST_GROUP_ROWS_IN_SPLIT1 = 1_713_975
EXPECTED_FIRST_GROUP_POSTS_OUTSIDE_SPLIT1 = 12_446

MAIN_FILE_NAME = "pornpics_split1_cut_record_images_20260720.parquet"
SAFE_POST_ID_RE = re.compile(r"^[0-9]+$")


def utc_now() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(UTC).isoformat()


def normalize_r2_base_url(base_url: str) -> str:
    """Normalize and validate the canonical public CDN base URL."""
    value = base_url.strip()
    if not value.startswith("https://"):
        raise ValueError("r2 base URL 必须使用 https://")
    if "?" in value or "#" in value:
        raise ValueError("r2 base URL 不得包含查询参数或 fragment")
    if not value.endswith("/"):
        value += "/"
    if value != DEFAULT_R2_BASE_URL:
        raise ValueError(
            "r2 base URL 必须使用 pornpics-cropped-v1 公开 CDN："
            f"{DEFAULT_R2_BASE_URL}"
        )
    return value


def build_cut_key(post_id: str | int, image_index: int) -> str:
    """Build the production cut key without changing the source image index."""
    normalized_post_id = str(post_id).strip()
    if not SAFE_POST_ID_RE.fullmatch(normalized_post_id):
        raise ValueError(f"非法 post_id: {post_id!r}")
    normalized_index = int(image_index)
    if normalized_index < 0:
        raise ValueError(f"非法 image_index: {image_index!r}")
    return f"cut/{normalized_post_id}/{normalized_index}.webp"


def build_cut_url(base_url: str, post_id: str | int, image_index: int) -> str:
    """Build the canonical unsigned R2 object URL."""
    return normalize_r2_base_url(base_url) + build_cut_key(post_id, image_index)


def choose_image_name(
    inventory_name: str | None,
    actual_r2_image_name: str | None,
    image_index: int,
) -> str:
    """Choose the inventory image name with a deterministic inventory fallback."""
    for candidate in (inventory_name, actual_r2_image_name):
        if candidate is not None and str(candidate).strip():
            return str(candidate).strip()
    return f"{int(image_index)}.webp"


def require_new_output_path(path: Path) -> None:
    """Allow a missing or empty directory, but refuse to overwrite content."""
    if not path.exists():
        return
    if not path.is_dir():
        raise FileExistsError(f"输出路径已存在且不是目录，拒绝覆盖: {path}")
    if any(path.iterdir()):
        raise FileExistsError(f"输出目录已存在且非空，拒绝覆盖: {path}")


def sha256_file(path: Path, chunk_size: int = 8 * 1024 * 1024) -> str:
    """Calculate a file SHA-256 without loading it into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def sql_string(value: str | Path) -> str:
    """Quote a value for a DuckDB SQL string literal."""
    return "'" + str(value).replace("'", "''") + "'"


def json_dump(path: Path, payload: object) -> None:
    """Write stable UTF-8 JSON."""
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def setup_logging(log_path: Path) -> None:
    """Configure console and persistent build logging."""
    LOGGER.setLevel(logging.INFO)
    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s %(message)s", datefmt="%Y-%m-%dT%H:%M:%S"
    )
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    LOGGER.handlers.clear()
    LOGGER.addHandler(console)
    LOGGER.addHandler(file_handler)


def _archive_manifest_path(archive_path: Path) -> Path:
    suffix = ".tar.zst"
    if not archive_path.name.endswith(suffix):
        raise ValueError(f"不是 tar.zst 归档: {archive_path}")
    return archive_path.with_name(
        archive_path.name[: -len(suffix)] + ".manifest.json"
    )


def _iter_state_records(
    archive_path: Path,
) -> tuple[Iterator[dict[str, object]], dict[str, object]]:
    manifest_path = _archive_manifest_path(archive_path)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    expected_rows = int(manifest["rows"]["uploaded_state"])
    node = str(manifest["node"])

    def iterator() -> Iterator[dict[str, object]]:
        found = False
        with archive_path.open("rb") as compressed:
            with zstandard.ZstdDecompressor().stream_reader(compressed) as reader:
                with tarfile.open(fileobj=reader, mode="r|") as archive:
                    for member in archive:
                        if not member.isfile() or not member.name.endswith(
                            "_uploaded_state.jsonl"
                        ):
                            continue
                        if found:
                            raise RuntimeError(
                                f"{archive_path.name} 含多个 uploaded state"
                            )
                        found = True
                        extracted = archive.extractfile(member)
                        if extracted is None:
                            raise RuntimeError(f"无法读取归档成员: {member.name}")
                        for line_number, raw_line in enumerate(extracted, start=1):
                            if not raw_line.strip():
                                continue
                            try:
                                record = json.loads(raw_line)
                            except json.JSONDecodeError as exc:
                                raise ValueError(
                                    f"{archive_path.name}:{line_number} JSON 无效"
                                ) from exc
                            yield record
        if not found:
            raise RuntimeError(f"{archive_path.name} 未找到 uploaded state")

    return iterator(), {
        "node": node,
        "expected_rows": expected_rows,
        "archive": archive_path.name,
        "archive_bytes": archive_path.stat().st_size,
        "archive_sha256": manifest["archive"]["sha256"],
    }


def prepare_uploaded_state_evidence(
    archives: Iterable[Path],
    output_parquet: Path,
    metadata_path: Path,
    *,
    expected_rows: int,
) -> dict[str, object]:
    """Stream uploaded-state members from zstd archives into compact Parquet."""
    if output_parquet.exists() and metadata_path.exists():
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
        parquet_file = pq.ParquetFile(output_parquet)
        if (
            parquet_file.metadata.num_rows == expected_rows
            and metadata.get("rows") == expected_rows
            and metadata.get("parquet_sha256") == sha256_file(output_parquet)
        ):
            LOGGER.info("复用已校验的新上传证据: %s", output_parquet)
            return metadata
        raise RuntimeError("已有 uploaded state 证据未通过复用校验")

    schema = pa.schema(
        [
            pa.field("post_id", pa.string(), nullable=False),
            pa.field("image_index", pa.int32(), nullable=False),
            pa.field("cut_key", pa.string(), nullable=False),
            pa.field("node", pa.string(), nullable=False),
        ]
    )
    writer = pq.ParquetWriter(
        output_parquet,
        schema,
        compression="zstd",
        use_dictionary=True,
        write_statistics=True,
    )
    batch_size = 100_000
    post_ids: list[str] = []
    image_indices: list[int] = []
    cut_keys: list[str] = []
    nodes: list[str] = []
    total_rows = 0
    archive_summaries: list[dict[str, object]] = []

    def flush() -> None:
        if not post_ids:
            return
        writer.write_table(
            pa.Table.from_arrays(
                [
                    pa.array(post_ids, type=pa.string()),
                    pa.array(image_indices, type=pa.int32()),
                    pa.array(cut_keys, type=pa.string()),
                    pa.array(nodes, type=pa.string()),
                ],
                schema=schema,
            ),
            row_group_size=batch_size,
        )
        post_ids.clear()
        image_indices.clear()
        cut_keys.clear()
        nodes.clear()

    try:
        for archive_path in archives:
            records, archive_summary = _iter_state_records(archive_path)
            node = str(archive_summary["node"])
            archive_rows = 0
            LOGGER.info("解析 %s 的 uploaded state", archive_path.name)
            for record in records:
                post_id = str(record.get("post_id", "")).strip()
                image_index = int(record.get("image_index", -1))
                upload_key = str(record.get("upload_key", "")).strip()
                bucket = str(record.get("r2_bucket", "")).strip()
                expected_key = build_cut_key(post_id, image_index)
                if bucket != "pornpics-cropped-v1":
                    raise ValueError(
                        f"{archive_path.name} 出现错误 bucket: {bucket!r}"
                    )
                if upload_key != expected_key:
                    raise ValueError(
                        f"{archive_path.name} key 不符合规则: {upload_key!r}"
                    )
                post_ids.append(post_id)
                image_indices.append(image_index)
                cut_keys.append(upload_key)
                nodes.append(node)
                archive_rows += 1
                total_rows += 1
                if len(post_ids) >= batch_size:
                    flush()
            if archive_rows != int(archive_summary["expected_rows"]):
                raise RuntimeError(
                    f"{archive_path.name} state 行数 {archive_rows} != "
                    f"{archive_summary['expected_rows']}"
                )
            archive_summary["rows"] = archive_rows
            archive_summaries.append(archive_summary)
            LOGGER.info("%s: %,d 行", node, archive_rows)
        flush()
    finally:
        writer.close()

    if total_rows != expected_rows:
        raise RuntimeError(f"新上传证据行数 {total_rows} != {expected_rows}")
    metadata = {
        "generated_at_utc": utc_now(),
        "rows": total_rows,
        "parquet": output_parquet.name,
        "parquet_bytes": output_parquet.stat().st_size,
        "parquet_sha256": sha256_file(output_parquet),
        "archives": archive_summaries,
    }
    json_dump(metadata_path, metadata)
    return metadata


def connect_duckdb(database_path: Path, temp_directory: Path) -> duckdb.DuckDBPyConnection:
    """Open a bounded local DuckDB build database."""
    temp_directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(database_path))
    connection.execute("SET threads=8")
    connection.execute("SET memory_limit='16GB'")
    connection.execute(f"SET temp_directory={sql_string(temp_directory)}")
    connection.execute("SET preserve_insertion_order=false")
    return connection


def scalar(connection: duckdb.DuckDBPyConnection, query: str) -> object:
    """Return the first scalar result from a query."""
    return connection.execute(query).fetchone()[0]


def assert_equal(actual: object, expected: object, name: str) -> None:
    """Raise with an explicit count label."""
    if actual != expected:
        raise RuntimeError(f"{name}: {actual!r} != {expected!r}")


def create_build_relations(
    connection: duckdb.DuckDBPyConnection,
    *,
    post_id_files: list[Path],
    routes_path: Path,
    completed_manifest_path: Path,
    state_evidence_path: Path,
    inventory_dir: Path,
    first_group_path: Path,
) -> dict[str, int]:
    """Create normalized post, route, completion, and label relations."""
    post_files_sql = ", ".join(sql_string(path) for path in post_id_files)
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE split1_posts AS
        SELECT DISTINCT trim(column0) AS post_id
        FROM read_csv(
            [{post_files_sql}],
            header=false,
            columns={{'column0':'VARCHAR'}},
            auto_detect=false
        )
        WHERE trim(column0) <> ''
        """
    )
    raw_split1_posts = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM read_csv(
                [{post_files_sql}],
                header=false,
                columns={{'column0':'VARCHAR'}},
                auto_detect=false
            )
            WHERE trim(column0) <> ''
            """,
        )
    )
    split1_posts = int(scalar(connection, "SELECT count(*) FROM split1_posts"))
    assert_equal(raw_split1_posts, EXPECTED_SPLIT1_POSTS, "split1 原始 post 行数")
    assert_equal(split1_posts, EXPECTED_SPLIT1_POSTS, "split1 post 数")

    first_group_rows = pq.ParquetFile(first_group_path).metadata.num_rows
    first_group_posts = int(
        scalar(
            connection,
            f"""
            SELECT count(DISTINCT post_id)
            FROM read_parquet({sql_string(first_group_path)})
            """,
        )
    )
    first_group_rows_in_split1 = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM read_parquet({sql_string(first_group_path)}) f
            INNER JOIN split1_posts s
                ON f.post_id::VARCHAR = s.post_id
            """,
        )
    )
    first_group_posts_outside_split1 = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM (
                SELECT DISTINCT f.post_id::VARCHAR AS post_id
                FROM read_parquet({sql_string(first_group_path)}) f
            ) source
            LEFT JOIN split1_posts s USING (post_id)
            WHERE s.post_id IS NULL
            """,
        )
    )
    assert_equal(first_group_rows, EXPECTED_FIRST_GROUP_ROWS, "第一批封面行数")
    assert_equal(first_group_posts, EXPECTED_FIRST_GROUP_POSTS, "第一批封面 post 数")
    assert_equal(
        first_group_rows_in_split1,
        EXPECTED_FIRST_GROUP_ROWS_IN_SPLIT1,
        "当前 split1 覆盖的第一批封面行数",
    )
    assert_equal(
        first_group_posts_outside_split1,
        EXPECTED_FIRST_GROUP_POSTS_OUTSIDE_SPLIT1,
        "第一批来源但不在当前 split1 的 post 数",
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE post_route_status AS
        SELECT
            r.post_id,
            count(*)::BIGINT AS route_image_count,
            sum(
                CASE WHEN NOT (
                    r.source_is_valid
                    AND r.source_http_status = 200
                    AND r.source_url IS NOT NULL
                    AND trim(r.source_url) <> ''
                ) THEN 1 ELSE 0 END
            )::BIGINT AS missing_source_image_count,
            bool_and(
                r.source_is_valid
                AND r.source_http_status = 200
                AND r.source_url IS NOT NULL
                AND trim(r.source_url) <> ''
            ) AS route_complete
        FROM read_parquet({sql_string(routes_path)}) r
        INNER JOIN split1_posts s USING (post_id)
        GROUP BY r.post_id
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE TABLE complete_posts AS
        SELECT post_id, route_image_count
        FROM post_route_status
        WHERE route_complete
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE TABLE incomplete_posts AS
        SELECT post_id, route_image_count, missing_source_image_count
        FROM post_route_status
        WHERE NOT route_complete
        """
    )

    route_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM post_route_status")
    )
    complete_posts = int(scalar(connection, "SELECT count(*) FROM complete_posts"))
    complete_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM complete_posts")
    )
    incomplete_posts = int(
        scalar(connection, "SELECT count(*) FROM incomplete_posts")
    )
    incomplete_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM incomplete_posts")
    )
    assert_equal(route_images, EXPECTED_ROUTE_IMAGES, "split1 route image 数")
    assert_equal(complete_posts, EXPECTED_COMPLETE_POSTS, "完整 post 数")
    assert_equal(complete_images, EXPECTED_COMPLETE_IMAGES, "完整 post image 数")
    assert_equal(incomplete_posts, EXPECTED_INCOMPLETE_POSTS, "隔离 post 数")
    assert_equal(incomplete_images, EXPECTED_INCOMPLETE_IMAGES, "隔离 image 数")

    active_manifest_rows = pq.ParquetFile(completed_manifest_path).metadata.num_rows
    assert_equal(
        active_manifest_rows,
        EXPECTED_ACTIVE_MANIFEST_ROWS,
        "active completed manifest 全量行数",
    )
    actual_manifest_sha256 = sha256_file(completed_manifest_path)
    assert_equal(
        actual_manifest_sha256,
        EXPECTED_ACTIVE_MANIFEST_SHA256,
        "active completed manifest SHA-256",
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE active_split1 AS
        SELECT
            a.post_id,
            a.image_index::INTEGER AS image_index,
            a.new_r2_key AS cut_key
        FROM read_parquet({sql_string(completed_manifest_path)}) a
        INNER JOIN split1_posts s USING (post_id)
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE new_split1 AS
        SELECT post_id, image_index, cut_key
        FROM read_parquet({sql_string(state_evidence_path)})
        """
    )

    invalid_active_keys = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM active_split1
            WHERE cut_key <> concat(
                'cut/', post_id, '/', image_index::VARCHAR, '.webp'
            )
            """,
        )
    )
    invalid_new_keys = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM new_split1
            WHERE cut_key <> concat(
                'cut/', post_id, '/', image_index::VARCHAR, '.webp'
            )
            """,
        )
    )
    assert_equal(invalid_active_keys, 0, "旧完成清单非法 key")
    assert_equal(invalid_new_keys, 0, "新上传 state 非法 key")

    connection.execute(
        """
        CREATE OR REPLACE TABLE completion_evidence AS
        SELECT
            post_id,
            image_index,
            min(cut_key) AS cut_key,
            bool_or(evidence_source = 'active_completed_manifest') AS in_active,
            bool_or(evidence_source = 'split1_uploaded_state') AS in_new_state
        FROM (
            SELECT
                post_id,
                image_index,
                cut_key,
                'active_completed_manifest' AS evidence_source
            FROM active_split1
            UNION ALL
            SELECT
                post_id,
                image_index,
                cut_key,
                'split1_uploaded_state' AS evidence_source
            FROM new_split1
        )
        GROUP BY post_id, image_index
        HAVING count(DISTINCT cut_key) = 1
        """
    )
    evidence_conflicts = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM (
                SELECT post_id, image_index
                FROM (
                    SELECT post_id, image_index, cut_key FROM active_split1
                    UNION ALL
                    SELECT post_id, image_index, cut_key FROM new_split1
                )
                GROUP BY post_id, image_index
                HAVING count(DISTINCT cut_key) <> 1
            )
            """,
        )
    )
    active_split1 = int(scalar(connection, "SELECT count(*) FROM active_split1"))
    active_split1_unique = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM (
                SELECT DISTINCT post_id, image_index FROM active_split1
            )
            """,
        )
    )
    new_split1 = int(scalar(connection, "SELECT count(*) FROM new_split1"))
    new_split1_unique = int(
        scalar(
            connection,
            "SELECT count(*) FROM (SELECT DISTINCT post_id,image_index FROM new_split1)",
        )
    )
    active_new_overlap = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM active_split1 a
            INNER JOIN new_split1 n USING (post_id, image_index)
            """,
        )
    )
    assert_equal(active_split1, EXPECTED_PROTECTED_IMAGES, "split1 旧完成 image 数")
    assert_equal(
        active_split1_unique,
        EXPECTED_PROTECTED_IMAGES,
        "split1 旧完成 identity 唯一数",
    )
    assert_equal(new_split1, EXPECTED_NEW_STATE_IMAGES, "split1 新上传 state 行数")
    assert_equal(
        new_split1_unique,
        EXPECTED_NEW_STATE_IMAGES,
        "split1 新上传 identity 唯一数",
    )
    assert_equal(active_new_overlap, 0, "旧完成与新上传交集")
    assert_equal(evidence_conflicts, 0, "完成证据 key 冲突")
    completion_evidence_images = int(
        scalar(connection, "SELECT count(*) FROM completion_evidence")
    )
    assert_equal(
        completion_evidence_images,
        EXPECTED_PROTECTED_IMAGES + EXPECTED_NEW_STATE_IMAGES,
        "split1 完成证据 identity 数",
    )

    images_path = inventory_dir / "images.parquet"
    actual_path = inventory_dir / "image_actual_r2_url.parquet"
    labels_path = inventory_dir / "post_labels.parquet"
    connection.execute(
        f"""
        CREATE OR REPLACE VIEW split1_inventory_images AS
        SELECT
            i.post_id::VARCHAR AS post_id,
            i.image_index::INTEGER AS image_index,
            coalesce(
                nullif(trim(i.image_name), ''),
                nullif(trim(a.actual_r2_image_name), ''),
                concat(i.image_index::VARCHAR, '.webp')
            ) AS image_name,
            i.image_name AS inventory_image_name,
            a.actual_r2_image_name
        FROM read_parquet({sql_string(images_path)}) i
        INNER JOIN split1_posts s
            ON i.post_id::VARCHAR = s.post_id
        LEFT JOIN read_parquet({sql_string(actual_path)}) a
            ON i.post_id = a.post_id
            AND i.image_index = a.image_index
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE VIEW deliverable_images AS
        SELECT i.*
        FROM split1_inventory_images i
        INNER JOIN completion_evidence e USING (post_id, image_index)
        """
    )
    split1_inventory_rows = int(
        scalar(connection, "SELECT count(*) FROM split1_inventory_images")
    )
    deliverable_identity_rows = int(
        scalar(connection, "SELECT count(*) FROM deliverable_images")
    )
    deliverable_identity_unique = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM (
                SELECT DISTINCT post_id, image_index
                FROM deliverable_images
            )
            """,
        )
    )
    deliverable_posts = int(
        scalar(connection, "SELECT count(DISTINCT post_id) FROM deliverable_images")
    )
    assert_equal(
        split1_inventory_rows, EXPECTED_ROUTE_IMAGES, "inventory split1 image 行数"
    )
    assert_equal(
        deliverable_identity_rows,
        EXPECTED_DELIVERABLE_IMAGES,
        "inventory 有 cut 证据 image 行数",
    )
    assert_equal(
        deliverable_identity_unique,
        EXPECTED_DELIVERABLE_IMAGES,
        "inventory 有 cut 证据 image identity 唯一数",
    )
    assert_equal(
        deliverable_posts,
        EXPECTED_DELIVERABLE_POSTS,
        "有 cut 证据的交付 post 数",
    )

    completion_evidence_missing_inventory = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM completion_evidence e
            LEFT JOIN split1_inventory_images i USING (post_id, image_index)
            WHERE i.post_id IS NULL
            """,
        )
    )
    blocked_images = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM split1_inventory_images i
            LEFT JOIN completion_evidence e USING (post_id, image_index)
            WHERE e.post_id IS NULL
            """,
        )
    )
    partial_posts_with_cut = int(
        scalar(
            connection,
            """
            SELECT count(DISTINCT d.post_id)
            FROM deliverable_images d
            INNER JOIN incomplete_posts p USING (post_id)
            """,
        )
    )
    assert_equal(
        completion_evidence_missing_inventory,
        0,
        "完成证据缺 inventory image",
    )
    assert_equal(blocked_images, EXPECTED_BLOCKED_IMAGES, "无 cut 证据 image 数")
    assert_equal(
        partial_posts_with_cut,
        EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "有部分 cut 记录的不完整 post 数",
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE post_label_lists AS
        SELECT
            l.post_id::VARCHAR AS post_id,
            list_sort(
                list(DISTINCT l.normalized_label)
                FILTER (WHERE l.label_type = 'category')
            ) AS category,
            list_sort(
                list(DISTINCT l.normalized_label)
                FILTER (WHERE l.label_type = 'tag')
            ) AS post_tag
        FROM read_parquet({sql_string(labels_path)}) l
        INNER JOIN (
            SELECT DISTINCT post_id FROM deliverable_images
        ) d
            ON l.post_id::VARCHAR = d.post_id
        WHERE l.label_type IN ('category', 'tag')
        GROUP BY l.post_id
        """
    )
    label_posts = int(scalar(connection, "SELECT count(*) FROM post_label_lists"))
    empty_labels = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM post_label_lists
            WHERE category IS NULL OR len(category) = 0
               OR post_tag IS NULL OR len(post_tag) = 0
            """,
        )
    )
    assert_equal(label_posts, EXPECTED_DELIVERABLE_POSTS, "标签聚合 post 数")
    assert_equal(empty_labels, 0, "缺 category 或 post_tag 的交付 post")

    return {
        "first_group_cover_rows": first_group_rows,
        "first_group_posts": first_group_posts,
        "first_group_cover_rows_in_split1": first_group_rows_in_split1,
        "first_group_posts_outside_split1": first_group_posts_outside_split1,
        "split1_posts": split1_posts,
        "route_images": route_images,
        "complete_posts": complete_posts,
        "complete_images": complete_images,
        "incomplete_posts": incomplete_posts,
        "incomplete_images": incomplete_images,
        "active_split1_images": active_split1,
        "new_state_images": new_split1,
        "completion_evidence_images": completion_evidence_images,
        "deliverable_posts": deliverable_posts,
        "deliverable_images": deliverable_identity_rows,
        "partial_posts_with_cut": partial_posts_with_cut,
        "blocked_images": blocked_images,
        "completion_evidence_missing_inventory": (
            completion_evidence_missing_inventory
        ),
        "label_posts": label_posts,
    }


def write_main_parquet(
    connection: duckdb.DuckDBPyConnection,
    output_path: Path,
    r2_base_url: str,
) -> None:
    """Write the six-column delivery Parquet in stable post/image order."""
    base_url = normalize_r2_base_url(r2_base_url)
    connection.execute(
        f"""
        COPY (
            SELECT
                e.post_id::VARCHAR AS post_id,
                e.image_name::VARCHAR AS image_name,
                e.image_index::INTEGER AS image_index,
                concat(
                    {sql_string(base_url)},
                    'cut/',
                    e.post_id,
                    '/',
                    e.image_index::VARCHAR,
                    '.webp'
                )::VARCHAR AS url,
                l.category,
                l.post_tag
            FROM deliverable_images e
            INNER JOIN post_label_lists l USING (post_id)
            ORDER BY try_cast(e.post_id AS BIGINT), e.image_index
        )
        TO {sql_string(output_path)}
        (
            FORMAT PARQUET,
            COMPRESSION ZSTD,
            ROW_GROUP_SIZE 131072,
            STRING_DICTIONARY_PAGE_SIZE_LIMIT 1048576
        )
        """
    )


def write_internal_audit(
    connection: duckdb.DuckDBPyConnection,
    audit_dir: Path,
    routes_path: Path,
) -> dict[str, int]:
    """Write CSV evidence for fail-closed incomplete posts and their images."""
    incomplete_posts_path = audit_dir / "split1_incomplete_posts_20260720.csv"
    incomplete_images_path = audit_dir / "split1_incomplete_images_20260720.csv"
    connection.execute(
        f"""
        COPY (
            SELECT
                p.post_id,
                p.route_image_count,
                p.missing_source_image_count,
                count(*) FILTER (WHERE e.in_active) AS protected_completed_images,
                count(*) FILTER (WHERE e.in_new_state) AS new_state_images,
                count(*) FILTER (WHERE e.post_id IS NOT NULL)
                    AS included_in_main_images,
                p.route_image_count
                    - count(*) FILTER (WHERE e.post_id IS NOT NULL)
                    AS not_confirmed_images
            FROM incomplete_posts p
            INNER JOIN read_parquet(
                {sql_string(routes_path)}
            ) r USING (post_id)
            LEFT JOIN completion_evidence e
                ON r.post_id = e.post_id
                AND r.image_index = e.image_index
            GROUP BY
                p.post_id,
                p.route_image_count,
                p.missing_source_image_count
            ORDER BY try_cast(p.post_id AS BIGINT)
        )
        TO {sql_string(incomplete_posts_path)}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    connection.execute(
        f"""
        COPY (
            SELECT
                r.post_id,
                r.image_index,
                coalesce(
                    nullif(trim(r.image_name), ''),
                    concat(r.image_index::VARCHAR, '.webp')
                ) AS image_name,
                r.source_is_valid,
                r.source_http_status,
                e.post_id IS NOT NULL AS included_in_main,
                CASE
                    WHEN e.in_active THEN 'protected_completed_before_split1'
                    WHEN e.in_new_state THEN 'split1_uploaded_state'
                    WHEN NOT (
                        r.source_is_valid
                        AND r.source_http_status = 200
                        AND r.source_url IS NOT NULL
                        AND trim(r.source_url) <> ''
                    ) THEN 'missing_source_http_200'
                    ELSE 'whole_post_fail_closed_sibling'
                END AS completion_status
            FROM read_parquet({sql_string(routes_path)}) r
            INNER JOIN incomplete_posts p USING (post_id)
            LEFT JOIN completion_evidence e
                ON r.post_id = e.post_id
                AND r.image_index = e.image_index
            ORDER BY try_cast(r.post_id AS BIGINT), r.image_index
        )
        TO {sql_string(incomplete_images_path)}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    counts = {
        "incomplete_posts": int(
            scalar(connection, "SELECT count(*) FROM incomplete_posts")
        ),
        "incomplete_images": int(
            scalar(
                connection,
                "SELECT sum(route_image_count) FROM incomplete_posts",
            )
        ),
        "protected_completed_images": int(
            scalar(
                connection,
                """
                SELECT count(*)
                FROM completion_evidence e
                INNER JOIN incomplete_posts p USING (post_id)
                WHERE e.in_active
                """,
            )
        ),
        "new_state_images": int(
            scalar(
                connection,
                """
                SELECT count(*)
                FROM completion_evidence e
                INNER JOIN incomplete_posts p USING (post_id)
                WHERE e.in_new_state
                """,
            )
        ),
        "partial_posts_in_main": int(
            scalar(
                connection,
                """
                SELECT count(DISTINCT e.post_id)
                FROM completion_evidence e
                INNER JOIN incomplete_posts p USING (post_id)
                """,
            )
        ),
    }
    counts["not_confirmed_images"] = (
        counts["incomplete_images"]
        - counts["protected_completed_images"]
        - counts["new_state_images"]
    )
    assert_equal(
        counts["not_confirmed_images"],
        EXPECTED_BLOCKED_IMAGES,
        "不完整 post 未确认 image 数",
    )
    assert_equal(
        counts["partial_posts_in_main"],
        EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "进入主表的不完整 post 数",
    )
    return counts


def validate_main(
    connection: duckdb.DuckDBPyConnection,
    main_path: Path,
    r2_base_url: str,
) -> dict[str, object]:
    """Run full set, schema, URL, identity, and label validation."""
    parquet_file = pq.ParquetFile(main_path)
    schema = parquet_file.schema_arrow
    expected_names = [
        "post_id",
        "image_name",
        "image_index",
        "url",
        "category",
        "post_tag",
    ]
    schema_names_match = schema.names == expected_names
    expected_types = [
        pa.string(),
        pa.string(),
        pa.int32(),
        pa.string(),
        pa.list_(pa.string()),
        pa.list_(pa.string()),
    ]
    schema_types_match = list(schema.types) == expected_types

    main_sql = f"read_parquet({sql_string(main_path)})"
    row_count = int(scalar(connection, f"SELECT count(*) FROM {main_sql}"))
    post_count = int(
        scalar(connection, f"SELECT count(DISTINCT post_id) FROM {main_sql}")
    )
    unique_identities = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM (
                SELECT DISTINCT post_id, image_index FROM {main_sql}
            )
            """,
        )
    )
    unique_urls = int(
        scalar(connection, f"SELECT count(DISTINCT url) FROM {main_sql}")
    )
    null_or_blank_core = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql}
            WHERE post_id IS NULL OR trim(post_id) = ''
               OR image_name IS NULL OR trim(image_name) = ''
               OR url IS NULL OR trim(url) = ''
               OR image_index IS NULL OR image_index < 0
            """,
        )
    )
    null_or_empty_labels = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql}
            WHERE category IS NULL OR len(category) = 0
               OR post_tag IS NULL OR len(post_tag) = 0
            """,
        )
    )
    base_url = normalize_r2_base_url(r2_base_url)
    invalid_urls = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql}
            WHERE url <> concat(
                {sql_string(base_url)},
                'cut/',
                post_id,
                '/',
                image_index::VARCHAR,
                '.webp'
            )
            """,
        )
    )
    main_missing_expected = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM deliverable_images e
            LEFT JOIN {main_sql} m USING (post_id, image_index)
            WHERE m.post_id IS NULL
            """,
        )
    )
    main_extra = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql} m
            LEFT JOIN deliverable_images e USING (post_id, image_index)
            WHERE e.post_id IS NULL
            """,
        )
    )
    main_missing_completion_evidence = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql} m
            LEFT JOIN completion_evidence e USING (post_id, image_index)
            WHERE e.post_id IS NULL
            """,
        )
    )
    label_mismatches = int(
        scalar(
            connection,
            f"""
            SELECT count(*)
            FROM {main_sql} m
            INNER JOIN post_label_lists l USING (post_id)
            WHERE m.category <> l.category OR m.post_tag <> l.post_tag
            """,
        )
    )
    image_name_fallback_actual = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM deliverable_images
            WHERE (inventory_image_name IS NULL OR trim(inventory_image_name) = '')
              AND actual_r2_image_name IS NOT NULL
              AND trim(actual_r2_image_name) <> ''
            """,
        )
    )
    image_name_fallback_synthetic = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM deliverable_images
            WHERE (inventory_image_name IS NULL OR trim(inventory_image_name) = '')
              AND (
                    actual_r2_image_name IS NULL
                    OR trim(actual_r2_image_name) = ''
              )
            """,
        )
    )

    checks = {
        "schema_names_match": schema_names_match,
        "schema_types_match": schema_types_match,
        "row_count": row_count,
        "post_count": post_count,
        "unique_identity_count": unique_identities,
        "unique_url_count": unique_urls,
        "null_or_blank_core_rows": null_or_blank_core,
        "null_or_empty_label_rows": null_or_empty_labels,
        "invalid_cut_url_rows": invalid_urls,
        "main_missing_expected_rows": main_missing_expected,
        "main_extra_rows": main_extra,
        "main_missing_completion_evidence_rows": main_missing_completion_evidence,
        "label_mismatch_rows": label_mismatches,
        "image_name_fallback_from_actual_r2_name": image_name_fallback_actual,
        "image_name_synthetic_fallback": image_name_fallback_synthetic,
    }
    expected_zero = [
        "null_or_blank_core_rows",
        "null_or_empty_label_rows",
        "invalid_cut_url_rows",
        "main_missing_expected_rows",
        "main_extra_rows",
        "main_missing_completion_evidence_rows",
        "label_mismatch_rows",
        "image_name_synthetic_fallback",
    ]
    status = (
        schema_names_match
        and schema_types_match
        and row_count == EXPECTED_DELIVERABLE_IMAGES
        and post_count == EXPECTED_DELIVERABLE_POSTS
        and unique_identities == EXPECTED_DELIVERABLE_IMAGES
        and unique_urls == EXPECTED_DELIVERABLE_IMAGES
        and all(checks[name] == 0 for name in expected_zero)
    )
    checks["status"] = "passed" if status else "failed"
    if not status:
        raise RuntimeError(f"主交付校验失败: {checks}")
    return checks


def write_samples_and_sql(
    connection: duckdb.DuckDBPyConnection,
    staging_dir: Path,
    main_path: Path,
) -> None:
    """Write compact preview files and a DuckDB opening helper."""
    main_sql = f"read_parquet({sql_string(main_path)})"
    connection.execute(
        f"""
        COPY (
            SELECT * FROM {main_sql}
            ORDER BY try_cast(post_id AS BIGINT), image_index
            LIMIT 20
        )
        TO {sql_string(staging_dir / 'sample_head20.csv')}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    connection.execute(
        f"""
        COPY (
            SELECT *
            FROM {main_sql}
            USING SAMPLE reservoir(100 ROWS) REPEATABLE(20260720)
            ORDER BY try_cast(post_id AS BIGINT), image_index
        )
        TO {sql_string(staging_dir / 'sample_random100.csv')}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    (staging_dir / "open_with_duckdb.sql").write_text(
        "CREATE OR REPLACE VIEW pornpics_split1_cut_images AS\n"
        f"SELECT * FROM read_parquet('{MAIN_FILE_NAME}');\n\n"
        "SELECT * FROM pornpics_split1_cut_images LIMIT 10;\n",
        encoding="utf-8",
    )


def write_delivery_docs(
    staging_dir: Path,
    validation: dict[str, object],
    build_counts: dict[str, int],
    audit_counts: dict[str, int],
    r2_base_url: str,
    first_group_path: Path,
    inventory_dir: Path,
) -> None:
    """Write Chinese-first package documentation and selection summary."""
    public_cdn_base_url = normalize_r2_base_url(r2_base_url)
    readme = f"""# PornPics split1 有 cut 记录图片清单

主交付文件：`{MAIN_FILE_NAME}`

## 三层统计口径

### 1. 上游封面来源层

- 来源：`{first_group_path}`
- 命中封面图片：{build_counts['first_group_cover_rows']:,}
- 命中封面所属 post：{build_counts['first_group_posts']:,}
- 其中属于当前实际 split1 的封面图片：
  {build_counts['first_group_cover_rows_in_split1']:,}
- 上游来源中未进入当前 split1 的 post：
  {build_counts['first_group_posts_outside_split1']:,}

上游封面层只用于说明 split1 的来源，不是本交付主表的图片粒度。

### 2. 当前实际 split1 全图层

- split1 原始 post：{EXPECTED_SPLIT1_POSTS:,}
- split1 原始 image identity：{EXPECTED_ROUTE_IMAGES:,}
- 路由完整 post：{EXPECTED_COMPLETE_POSTS:,}
- 路由完整 post 图片：{EXPECTED_COMPLETE_IMAGES:,}
- 路由不完整 post：{EXPECTED_INCOMPLETE_POSTS:,}
- 路由不完整 post 图片：{EXPECTED_INCOMPLETE_IMAGES:,}

### 3. cut-record 主交付层

- 主表图片：{EXPECTED_DELIVERABLE_IMAGES:,}
- 主表 post：{EXPECTED_DELIVERABLE_POSTS:,}
- 完整 post：{EXPECTED_COMPLETE_POSTS:,}
- 有部分旧 cut 记录的不完整 post：
  {audit_counts['partial_posts_in_main']:,}
- 无成功/cut 记录、不进入主表：{audit_counts['not_confirmed_images']:,}

主表按图片 identity 判断：只要 `(post_id,image_index)` 命中旧完成 manifest
或 split1 本轮 uploaded state，就进入主表。路由不完整 post 中已有旧 cut
记录的 {audit_counts['protected_completed_images']:,} 张图片也进入主表；
其余 {audit_counts['not_confirmed_images']:,} 张不构造伪完成 URL。

## 主表字段

`post_id, image_name, image_index, url, category, post_tag`

- `post_id`：PornPics post ID，string。
- `image_name`：metadata inventory 原始图片名；为空时使用同一 inventory
  的实际 R2 图片名补齐。
- `image_index`：原始图片索引，int32，不重新编号。
- `url`：新桶公开 CDN URL，固定为
  `{public_cdn_base_url}cut/{{post_id}}/{{image_index}}.webp`。
- `category`：{CANONICAL_LABEL_CONTRACT}中的 category，`list<string>`。
- `post_tag`：{CANONICAL_LABEL_CONTRACT}中的 tag，`list<string>`。

不包含 title、description、原始图片 URL、Gemini target 标签或运行状态字段。
metadata 来源：`{inventory_dir}`。

## 完成证据

- 本轮 split1 上传 state：{build_counts['new_state_images']:,} 张。
- split1 命中的旧完成 manifest：{build_counts['active_split1_images']:,} 张。
- 完成证据无重叠并集：{build_counts['completion_evidence_images']:,} 张。
- 主表缺完成证据：{validation['main_missing_completion_evidence_rows']}。

## 打开

```sql
.read open_with_duckdb.sql
SELECT * FROM pornpics_split1_cut_images LIMIT 10;
```
"""
    (staging_dir / "README.md").write_text(readme, encoding="utf-8")

    schema = f"""# Schema

## `{MAIN_FILE_NAME}`

粒度：当前 split1 中一张有本轮成功或旧 cut manifest 记录的图片。

| Column | Parquet type | Meaning |
|---|---|---|
| `post_id` | `string` | PornPics post/gallery ID。 |
| `image_name` | `string` | metadata inventory 图片名。 |
| `image_index` | `int32` | 原始图片索引，不重新编号。 |
| `url` | `string` | `{public_cdn_base_url}cut/{{post_id}}/{{image_index}}.webp`。 |
| `category` | `list<string>` | {CANONICAL_LABEL_CONTRACT}中的 category。 |
| `post_tag` | `list<string>` | {CANONICAL_LABEL_CONTRACT}中的 tag。 |
"""
    (staging_dir / "SCHEMA.md").write_text(schema, encoding="utf-8")

    logic = f"""# Split1 cut-record 图片选择逻辑（2026-07-20）

1. 上游第一批命中封面是 {EXPECTED_FIRST_GROUP_ROWS:,} 张、
   {EXPECTED_FIRST_GROUP_POSTS:,} 个 post；当前实际生产 split1 是其中
   {EXPECTED_SPLIT1_POSTS:,} 个 post。
2. 当前 split1 全图边界固定为 {EXPECTED_ROUTE_IMAGES:,} 个
   `(post_id,image_index)`。
3. 每个主表 identity 必须命中 active completed manifest 或四节点 split1
   uploaded state。
4. 两类完成证据无重叠并集为 {EXPECTED_DELIVERABLE_IMAGES:,} 张、
   {EXPECTED_DELIVERABLE_POSTS:,} 个 post；不要求整个 post 路由完整。
5. 路由不完整 post 中已有 cut 记录的
   {audit_counts['protected_completed_images']:,} 张进入主表；没有 cut
   记录的 {audit_counts['not_confirmed_images']:,} 张不进入主表。
6. URL 只根据有完成证据的 identity 构造，固定为：
   `{public_cdn_base_url}cut/{{post_id}}/{{image_index}}.webp`。
7. category/tag 只取 full metadata inventory 的
   `post_labels.normalized_label`：对源 `label_value` 执行
   `lower(trim(label_value))` 后按 post 去重、排序；不合并 Gemini target 标签。
"""
    (staging_dir / "selection_and_completion_logic_20260720.md").write_text(
        logic, encoding="utf-8"
    )

    with (staging_dir / "selection_summary_20260720.csv").open(
        "w", encoding="utf-8", newline=""
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(["scope", "posts", "images", "included_in_main"])
        writer.writerow(
            [
                "upstream first-batch cover source",
                EXPECTED_FIRST_GROUP_POSTS,
                EXPECTED_FIRST_GROUP_ROWS,
                "lineage_only",
            ]
        )
        writer.writerow(
            [
                "split1 input",
                EXPECTED_SPLIT1_POSTS,
                EXPECTED_ROUTE_IMAGES,
                "boundary",
            ]
        )
        writer.writerow(
            [
                "route-complete posts",
                EXPECTED_COMPLETE_POSTS,
                EXPECTED_COMPLETE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "fail-closed incomplete posts",
                EXPECTED_INCOMPLETE_POSTS,
                EXPECTED_INCOMPLETE_IMAGES,
                "partial",
            ]
        )
        writer.writerow(
            [
                "incomplete-post protected completed images",
                "",
                audit_counts["protected_completed_images"],
                "yes",
            ]
        )
        writer.writerow(
            [
                "all images with uploaded/cut record",
                EXPECTED_DELIVERABLE_POSTS,
                EXPECTED_DELIVERABLE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "incomplete-post not confirmed images",
                "",
                audit_counts["not_confirmed_images"],
                "no",
            ]
        )


def build_manifest(staging_dir: Path, context: dict[str, object]) -> dict[str, object]:
    """Hash all package files except the manifest itself."""
    files: dict[str, dict[str, object]] = {}
    for path in sorted(staging_dir.rglob("*")):
        if not path.is_file() or path.name == "MANIFEST.json":
            continue
        relative = path.relative_to(staging_dir).as_posix()
        files[relative] = {
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }
    return {
        "created_at_utc": utc_now(),
        "dataset": MAIN_FILE_NAME,
        "grain": (
            "one split1 image with either uploaded-state or "
            "active-completed-manifest evidence"
        ),
        "output_schema": [
            "post_id",
            "image_name",
            "image_index",
            "url",
            "category",
            "post_tag",
        ],
        "context": context,
        "files": files,
    }


def build_manifest_context(
    *,
    r2_base_url: str,
    first_group_parquet: Path,
    inventory_dir: Path,
    handoff_dir: Path,
) -> dict[str, object]:
    """Build the split1 manifest context, including the canonical public CDN."""
    return {
        "split1_posts": EXPECTED_SPLIT1_POSTS,
        "split1_route_images": EXPECTED_ROUTE_IMAGES,
        "main_posts": EXPECTED_DELIVERABLE_POSTS,
        "main_images": EXPECTED_DELIVERABLE_IMAGES,
        "complete_posts": EXPECTED_COMPLETE_POSTS,
        "complete_post_images": EXPECTED_COMPLETE_IMAGES,
        "partial_posts_with_cut": EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "incomplete_posts": EXPECTED_INCOMPLETE_POSTS,
        "incomplete_images": EXPECTED_INCOMPLETE_IMAGES,
        "blocked_images_without_cut_record": EXPECTED_BLOCKED_IMAGES,
        "r2_bucket": "pornpics-cropped-v1",
        "r2_key_schema": "cut/{post_id}/{image_index}.webp",
        "public_base_url": normalize_r2_base_url(r2_base_url),
        "first_group_cover_source": str(first_group_parquet),
        "metadata_inventory": str(inventory_dir),
        "split1_handoff": str(handoff_dir),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--handoff-dir", type=Path, default=DEFAULT_HANDOFF)
    parser.add_argument("--inventory-dir", type=Path, default=DEFAULT_INVENTORY)
    parser.add_argument(
        "--first-group-parquet",
        type=Path,
        default=DEFAULT_FIRST_GROUP,
    )
    parser.add_argument("--routes-parquet", type=Path, default=DEFAULT_ROUTES)
    parser.add_argument(
        "--completed-manifest-parquet",
        type=Path,
        default=DEFAULT_COMPLETED_MANIFEST,
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--work-dir", type=Path, default=DEFAULT_WORK)
    parser.add_argument("--r2-base-url", default=DEFAULT_R2_BASE_URL)
    return parser.parse_args()


def validate_inputs(args: argparse.Namespace) -> tuple[list[Path], list[Path]]:
    """Validate all immutable source paths before creating the delivery."""
    required = [
        args.handoff_dir,
        args.inventory_dir,
        args.first_group_parquet,
        args.routes_parquet,
        args.completed_manifest_parquet,
        args.inventory_dir / "images.parquet",
        args.inventory_dir / "image_actual_r2_url.parquet",
        args.inventory_dir / "post_labels.parquet",
    ]
    for path in required:
        if not path.exists():
            raise FileNotFoundError(path)

    list_root = (
        args.handoff_dir
        / "lists"
        / "input"
        / "four_node_shards_v2"
        / "split_1_first_batch_hits"
    )
    post_id_files = [
        list_root / node / "post_ids.txt"
        for node in ("node32", "node16", "node8a", "node8b")
    ]
    for path in post_id_files:
        if not path.is_file():
            raise FileNotFoundError(path)

    archives = sorted(args.handoff_dir.glob("split_1_*_v2_complete.tar.zst"))
    if len(archives) != 4:
        raise RuntimeError(f"预期 4 个 split1 归档，实际 {len(archives)}")
    for archive in archives:
        if not _archive_manifest_path(archive).is_file():
            raise FileNotFoundError(_archive_manifest_path(archive))
    normalize_r2_base_url(args.r2_base_url)
    require_new_output_path(args.output_dir)
    return post_id_files, archives


def main() -> int:
    args = parse_args()
    post_id_files, archives = validate_inputs(args)

    args.work_dir.mkdir(parents=True, exist_ok=True)
    output_was_empty_directory = args.output_dir.is_dir()
    if output_was_empty_directory:
        staging_dir = args.output_dir
    else:
        staging_dir = args.output_dir.with_name(
            f".{args.output_dir.name}.building-{uuid.uuid4().hex[:8]}"
        )
        staging_dir.mkdir(parents=True)
    audit_dir = staging_dir / "_internal_audit"
    audit_dir.mkdir()
    setup_logging(audit_dir / "build.log")

    LOGGER.info("开始构建 split1 裁切图片交付")
    LOGGER.info("暂存目录: %s", staging_dir)
    state_evidence_path = args.work_dir / "split1_uploaded_state_evidence.parquet"
    state_evidence_metadata = (
        args.work_dir / "split1_uploaded_state_evidence.manifest.json"
    )
    state_summary = prepare_uploaded_state_evidence(
        archives,
        state_evidence_path,
        state_evidence_metadata,
        expected_rows=EXPECTED_NEW_STATE_IMAGES,
    )

    database_path = args.work_dir / "split1_cut_delivery_build.duckdb"
    connection = connect_duckdb(database_path, args.work_dir / "duckdb_tmp")
    try:
        build_counts = create_build_relations(
            connection,
            post_id_files=post_id_files,
            routes_path=args.routes_parquet,
            completed_manifest_path=args.completed_manifest_parquet,
            state_evidence_path=state_evidence_path,
            inventory_dir=args.inventory_dir,
            first_group_path=args.first_group_parquet,
        )
        main_path = staging_dir / MAIN_FILE_NAME
        write_main_parquet(connection, main_path, args.r2_base_url)
        audit_counts = write_internal_audit(
            connection, audit_dir, routes_path=args.routes_parquet
        )
        validation = validate_main(
            connection, main_path=main_path, r2_base_url=args.r2_base_url
        )
        write_samples_and_sql(connection, staging_dir, main_path)
        write_delivery_docs(
            staging_dir,
            validation=validation,
            build_counts=build_counts,
            audit_counts=audit_counts,
            r2_base_url=args.r2_base_url,
            first_group_path=args.first_group_parquet,
            inventory_dir=args.inventory_dir,
        )
        validation_payload = {
            "generated_at_utc": utc_now(),
            "status": validation["status"],
            "main": validation,
            "build_counts": build_counts,
            "incomplete_audit": audit_counts,
            "source_validation": {
                "active_completed_manifest_rows": EXPECTED_ACTIVE_MANIFEST_ROWS,
                "active_completed_manifest_sha256": (
                    EXPECTED_ACTIVE_MANIFEST_SHA256
                ),
                "uploaded_state_rows": state_summary["rows"],
            },
        }
        json_dump(staging_dir / "VALIDATION.json", validation_payload)
        json_dump(
            audit_dir / "completion_evidence_summary.json",
            {
                "generated_at_utc": utc_now(),
                "build_counts": build_counts,
                "incomplete_audit": audit_counts,
                "uploaded_state_evidence": state_summary,
            },
        )
        for handler in LOGGER.handlers:
            handler.flush()
        manifest = build_manifest(
            staging_dir,
            build_manifest_context(
                r2_base_url=args.r2_base_url,
                first_group_parquet=args.first_group_parquet,
                inventory_dir=args.inventory_dir,
                handoff_dir=args.handoff_dir,
            ),
        )
        json_dump(staging_dir / "MANIFEST.json", manifest)
    finally:
        connection.close()

    logging.shutdown()
    if staging_dir != args.output_dir:
        os.rename(staging_dir, args.output_dir)
    print(f"交付完成: {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
