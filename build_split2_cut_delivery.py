#!/usr/bin/env python3
"""Build the verified split2 cropped-image delivery package."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from build_split1_cut_delivery import (
    CANONICAL_LABEL_CONTRACT,
    _archive_manifest_path,
    prepare_uploaded_state_evidence,
    require_new_output_path,
    sha256_file,
    sql_string,
)


LOGGER = logging.getLogger("split2_cut_delivery")

DEFAULT_REPO = Path(r"F:\mikomiko\cut-codex-r2-audit")
DEFAULT_HANDOFF = DEFAULT_REPO / "output" / "split2_execution_handoff_20260720T1240Z"
DEFAULT_INVENTORY = Path(
    r"F:\mikomiko\2.5数据收集\pornpics二次探索"
    r"\out\pornpics_full_metadata_inventory_20260715"
)
DEFAULT_ROUTES = DEFAULT_REPO / "input" / "pornpics_post_image_routes_20260715.parquet"
DEFAULT_COMPLETED_MANIFEST = (
    DEFAULT_REPO
    / "output"
    / "split1_delivery_build_20260720"
    / "evidence"
    / "active_completed_manifest_v2.parquet"
)
DEFAULT_OUTPUT = Path(r"F:\mikomiko\2.5数据标注\输入名单\pornpics\split2_20260720")
DEFAULT_WORK = DEFAULT_REPO / "output" / "split2_delivery_build_20260720" / "work"
DEFAULT_R2_BASE_URL = (
    "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
)

MAIN_FILE_NAME = "pornpics_split2_cut_record_images_20260720.parquet"
PHASE = "split_2_multilingual_pornstars"
NODES = ("node32", "node16", "node8a", "node8b")
SAFE_POST_ID_RE = re.compile(r"^[0-9]+$")

EXPECTED_SPLIT2_POSTS = 319_936
EXPECTED_ROUTE_IMAGES = 5_510_292
EXPECTED_COMPLETE_POSTS = 319_871
EXPECTED_COMPLETE_IMAGES = 5_509_014
EXPECTED_INCOMPLETE_POSTS = 65
EXPECTED_INCOMPLETE_IMAGES = 1_278
EXPECTED_MISSING_SOURCE_IMAGES = 65
EXPECTED_ACTIVE_IMAGES = 0
EXPECTED_NEW_STATE_IMAGES = 5_509_014
EXPECTED_DELIVERABLE_POSTS = 319_871
EXPECTED_DELIVERABLE_IMAGES = 5_509_014
EXPECTED_PARTIAL_POSTS_WITH_CUT = 0
EXPECTED_BLOCKED_IMAGES = 1_278
EXPECTED_LABEL_SOURCE_POSTS = 319_852
EXPECTED_NO_LABEL_SOURCE_POSTS = 19
EXPECTED_NO_LABEL_SOURCE_IMAGES = 370
EXPECTED_EMPTY_CATEGORY_POSTS = 23
EXPECTED_EMPTY_CATEGORY_IMAGES = 450
EXPECTED_EMPTY_TAG_POSTS = 68_005
EXPECTED_EMPTY_TAG_IMAGES = 1_203_079
EXPECTED_ACTIVE_MANIFEST_ROWS = 7_234_690
EXPECTED_ACTIVE_MANIFEST_SHA256 = (
    "494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208"
)
EXPECTED_ROUTES_SHA256 = (
    "23ba836ad28504d261788a3c4b39aed712b3d42fe559e2eea549b0dade5a835e"
)


def utc_now() -> str:
    """Return an ISO-8601 UTC timestamp."""
    return datetime.now(UTC).isoformat()


def json_dump(path: Path, payload: object) -> None:
    """Write stable, UTF-8 JSON."""
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def normalize_r2_base_url(base_url: str) -> str:
    """Normalize and validate the requested public base URL."""
    value = base_url.strip()
    if not value.startswith("https://"):
        raise ValueError("base URL 必须使用 https://")
    if "?" in value or "#" in value:
        raise ValueError("base URL 不得包含查询参数或 fragment")
    if not value.endswith("/"):
        value += "/"
    if value != DEFAULT_R2_BASE_URL:
        raise ValueError(f"base URL 必须为 {DEFAULT_R2_BASE_URL}")
    return value


def build_cut_key(post_id: str | int, image_index: int) -> str:
    """Build the canonical cut key without renumbering the source image."""
    normalized_post_id = str(post_id).strip()
    if not SAFE_POST_ID_RE.fullmatch(normalized_post_id):
        raise ValueError(f"非法 post_id: {post_id!r}")
    normalized_index = int(image_index)
    if normalized_index < 0:
        raise ValueError(f"非法 image_index: {image_index!r}")
    return f"cut/{normalized_post_id}/{normalized_index}.webp"


def build_cut_url(base_url: str, post_id: str | int, image_index: int) -> str:
    """Build the public split2 cut URL."""
    return normalize_r2_base_url(base_url) + build_cut_key(post_id, image_index)


def assert_equal(actual: object, expected: object, label: str) -> None:
    """Raise with an explicit count label."""
    if actual != expected:
        raise RuntimeError(f"{label}: {actual!r} != {expected!r}")


def scalar(connection: duckdb.DuckDBPyConnection, query: str) -> object:
    """Return the first scalar from a query."""
    return connection.execute(query).fetchone()[0]


def setup_logging(log_path: Path) -> None:
    """Configure console and UTF-8 file logs."""
    LOGGER.setLevel(logging.INFO)
    LOGGER.handlers.clear()
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    console = logging.StreamHandler()
    console.setFormatter(formatter)
    LOGGER.addHandler(console)
    file_handler = logging.FileHandler(log_path, encoding="utf-8")
    file_handler.setFormatter(formatter)
    LOGGER.addHandler(file_handler)


def connect_duckdb(
    database_path: Path,
    temp_directory: Path,
) -> duckdb.DuckDBPyConnection:
    """Open a bounded local DuckDB build database."""
    temp_directory.mkdir(parents=True, exist_ok=True)
    connection = duckdb.connect(str(database_path))
    connection.execute("SET threads=8")
    connection.execute("SET memory_limit='16GB'")
    connection.execute(f"SET temp_directory={sql_string(temp_directory)}")
    connection.execute("SET preserve_insertion_order=false")
    return connection


def validate_inputs(
    args: argparse.Namespace,
) -> tuple[list[Path], list[Path]]:
    """Validate immutable sources and the empty destination."""
    required = [
        args.handoff_dir,
        args.inventory_dir,
        args.routes_parquet,
        args.completed_manifest_parquet,
        args.inventory_dir / "images.parquet",
        args.inventory_dir / "image_actual_r2_url.parquet",
        args.inventory_dir / "post_labels.parquet",
    ]
    for path in required:
        if not path.exists():
            raise FileNotFoundError(path)

    list_root = args.handoff_dir / "lists" / "input" / "four_node_shards_v2" / PHASE
    post_id_files = [list_root / node / "post_ids.txt" for node in NODES]
    for path in post_id_files:
        if not path.is_file():
            raise FileNotFoundError(path)

    archives = sorted(args.handoff_dir.glob("split_2_*_v2_complete.tar.zst"))
    assert_equal(len(archives), 4, "split2 完整归档数")
    for archive in archives:
        manifest_path = _archive_manifest_path(archive)
        if not manifest_path.is_file():
            raise FileNotFoundError(manifest_path)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert_equal(
            archive.stat().st_size,
            int(manifest["archive"]["bytes"]),
            f"{archive.name} 字节数",
        )
        assert_equal(
            sha256_file(archive),
            manifest["archive"]["sha256"],
            f"{archive.name} SHA-256",
        )
        assert_equal(
            manifest["failures"]["unresolved_unexpected_failures"],
            0,
            f"{archive.name} 未解决失败",
        )

    assert_equal(
        pq.ParquetFile(args.completed_manifest_parquet).metadata.num_rows,
        EXPECTED_ACTIVE_MANIFEST_ROWS,
        "active completed manifest 行数",
    )
    assert_equal(
        sha256_file(args.completed_manifest_parquet),
        EXPECTED_ACTIVE_MANIFEST_SHA256,
        "active completed manifest SHA-256",
    )
    assert_equal(
        sha256_file(args.routes_parquet),
        EXPECTED_ROUTES_SHA256,
        "逐图路由 SHA-256",
    )
    normalize_r2_base_url(args.r2_base_url)
    require_new_output_path(args.output_dir)
    return post_id_files, archives


def create_relations(
    connection: duckdb.DuckDBPyConnection,
    *,
    post_id_files: list[Path],
    routes_path: Path,
    completed_manifest_path: Path,
    state_evidence_path: Path,
    inventory_dir: Path,
) -> dict[str, int]:
    """Build the split2 boundary, evidence, inventory, and label relations."""
    post_files_sql = ", ".join(sql_string(path) for path in post_id_files)
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE split2_posts AS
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
    raw_posts = int(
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
    split2_posts = int(scalar(connection, "SELECT count(*) FROM split2_posts"))
    assert_equal(raw_posts, EXPECTED_SPLIT2_POSTS, "split2 原始 post 行数")
    assert_equal(split2_posts, EXPECTED_SPLIT2_POSTS, "split2 唯一 post 数")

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
        INNER JOIN split2_posts s USING (post_id)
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
    route_posts = int(scalar(connection, "SELECT count(*) FROM post_route_status"))
    route_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM post_route_status")
    )
    complete_posts = int(scalar(connection, "SELECT count(*) FROM complete_posts"))
    complete_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM complete_posts")
    )
    incomplete_posts = int(scalar(connection, "SELECT count(*) FROM incomplete_posts"))
    incomplete_images = int(
        scalar(connection, "SELECT sum(route_image_count) FROM incomplete_posts")
    )
    missing_source_images = int(
        scalar(
            connection, "SELECT sum(missing_source_image_count) FROM post_route_status"
        )
    )
    assert_equal(route_posts, EXPECTED_SPLIT2_POSTS, "有逐图路由的 split2 post")
    assert_equal(route_images, EXPECTED_ROUTE_IMAGES, "split2 route image 数")
    assert_equal(complete_posts, EXPECTED_COMPLETE_POSTS, "路由完整 post 数")
    assert_equal(complete_images, EXPECTED_COMPLETE_IMAGES, "路由完整 image 数")
    assert_equal(incomplete_posts, EXPECTED_INCOMPLETE_POSTS, "路由不完整 post 数")
    assert_equal(incomplete_images, EXPECTED_INCOMPLETE_IMAGES, "路由不完整 image 数")
    assert_equal(
        missing_source_images,
        EXPECTED_MISSING_SOURCE_IMAGES,
        "缺实际 HTTP 200 URL image 数",
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE active_split2 AS
        SELECT
            a.post_id,
            a.image_index::INTEGER AS image_index,
            a.new_r2_key AS cut_key
        FROM read_parquet({sql_string(completed_manifest_path)}) a
        INNER JOIN split2_posts s USING (post_id)
        """
    )
    connection.execute(
        f"""
        CREATE OR REPLACE TABLE new_split2 AS
        SELECT post_id, image_index, cut_key
        FROM read_parquet({sql_string(state_evidence_path)})
        """
    )
    connection.execute(
        """
        CREATE OR REPLACE TABLE completion_evidence AS
        SELECT
            post_id,
            image_index,
            min(cut_key) AS cut_key,
            bool_or(source = 'active_completed_manifest') AS in_active,
            bool_or(source = 'split2_uploaded_state') AS in_new_state
        FROM (
            SELECT
                post_id,
                image_index,
                cut_key,
                'active_completed_manifest' AS source
            FROM active_split2
            UNION ALL
            SELECT
                post_id,
                image_index,
                cut_key,
                'split2_uploaded_state' AS source
            FROM new_split2
        )
        GROUP BY post_id, image_index
        HAVING count(DISTINCT cut_key) = 1
        """
    )
    active_images = int(scalar(connection, "SELECT count(*) FROM active_split2"))
    active_unique = int(
        scalar(
            connection,
            "SELECT count(*) FROM (SELECT DISTINCT post_id,image_index FROM active_split2)",
        )
    )
    new_images = int(scalar(connection, "SELECT count(*) FROM new_split2"))
    new_unique = int(
        scalar(
            connection,
            "SELECT count(*) FROM (SELECT DISTINCT post_id,image_index FROM new_split2)",
        )
    )
    active_new_overlap = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM active_split2 a
            INNER JOIN new_split2 n USING (post_id, image_index)
            """,
        )
    )
    invalid_evidence_keys = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM completion_evidence
            WHERE cut_key <> concat(
                'cut/', post_id, '/', image_index::VARCHAR, '.webp'
            )
            """,
        )
    )
    completion_images = int(
        scalar(connection, "SELECT count(*) FROM completion_evidence")
    )
    assert_equal(active_images, EXPECTED_ACTIVE_IMAGES, "split2 旧完成 image 数")
    assert_equal(active_unique, EXPECTED_ACTIVE_IMAGES, "split2 旧完成唯一 identity")
    assert_equal(new_images, EXPECTED_NEW_STATE_IMAGES, "split2 uploaded state 行数")
    assert_equal(new_unique, EXPECTED_NEW_STATE_IMAGES, "split2 uploaded state 唯一数")
    assert_equal(active_new_overlap, 0, "旧完成与本轮 state 交集")
    assert_equal(invalid_evidence_keys, 0, "完成证据非法 cut key")
    assert_equal(
        completion_images,
        EXPECTED_DELIVERABLE_IMAGES,
        "split2 完成证据 identity 数",
    )

    images_path = inventory_dir / "images.parquet"
    actual_path = inventory_dir / "image_actual_r2_url.parquet"
    labels_path = inventory_dir / "post_labels.parquet"
    connection.execute(
        f"""
        CREATE OR REPLACE VIEW split2_inventory_images AS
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
        INNER JOIN split2_posts s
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
        FROM split2_inventory_images i
        INNER JOIN completion_evidence e USING (post_id, image_index)
        """
    )
    inventory_images = int(
        scalar(connection, "SELECT count(*) FROM split2_inventory_images")
    )
    deliverable_images = int(
        scalar(connection, "SELECT count(*) FROM deliverable_images")
    )
    deliverable_unique = int(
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
    evidence_missing_inventory = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM completion_evidence e
            LEFT JOIN split2_inventory_images i USING (post_id, image_index)
            WHERE i.post_id IS NULL
            """,
        )
    )
    blocked_images = int(
        scalar(
            connection,
            """
            SELECT count(*)
            FROM split2_inventory_images i
            LEFT JOIN completion_evidence e USING (post_id, image_index)
            WHERE e.post_id IS NULL
            """,
        )
    )
    partial_posts = int(
        scalar(
            connection,
            """
            SELECT count(DISTINCT d.post_id)
            FROM deliverable_images d
            INNER JOIN incomplete_posts p USING (post_id)
            """,
        )
    )
    assert_equal(inventory_images, EXPECTED_ROUTE_IMAGES, "inventory split2 image 数")
    assert_equal(deliverable_images, EXPECTED_DELIVERABLE_IMAGES, "主表 image 数")
    assert_equal(
        deliverable_unique, EXPECTED_DELIVERABLE_IMAGES, "主表 identity 唯一数"
    )
    assert_equal(deliverable_posts, EXPECTED_DELIVERABLE_POSTS, "主表 post 数")
    assert_equal(evidence_missing_inventory, 0, "完成证据缺 inventory image")
    assert_equal(blocked_images, EXPECTED_BLOCKED_IMAGES, "无 cut 证据 image 数")
    assert_equal(
        partial_posts,
        EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "有 cut 记录的不完整 post 数",
    )

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE aggregated_post_labels AS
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
    connection.execute(
        """
        CREATE OR REPLACE TABLE post_label_lists AS
        SELECT
            d.post_id,
            coalesce(l.category, []::VARCHAR[]) AS category,
            coalesce(l.post_tag, []::VARCHAR[]) AS post_tag,
            l.post_id IS NULL AS no_label_source
        FROM (
            SELECT DISTINCT post_id FROM deliverable_images
        ) d
        LEFT JOIN aggregated_post_labels l USING (post_id)
        """
    )
    label_posts = int(scalar(connection, "SELECT count(*) FROM post_label_lists"))
    label_source_posts = int(
        scalar(
            connection,
            "SELECT count(*) FROM post_label_lists WHERE NOT no_label_source",
        )
    )
    no_label_source_posts = int(
        scalar(
            connection,
            "SELECT count(*) FROM post_label_lists WHERE no_label_source",
        )
    )
    empty_category_posts = int(
        scalar(
            connection,
            "SELECT count(*) FROM post_label_lists WHERE len(category) = 0",
        )
    )
    empty_tag_posts = int(
        scalar(
            connection,
            "SELECT count(*) FROM post_label_lists WHERE len(post_tag) = 0",
        )
    )
    assert_equal(label_posts, EXPECTED_DELIVERABLE_POSTS, "标签聚合 post 数")
    assert_equal(label_source_posts, EXPECTED_LABEL_SOURCE_POSTS, "有标签来源 post 数")
    assert_equal(
        no_label_source_posts,
        EXPECTED_NO_LABEL_SOURCE_POSTS,
        "无 category/tag 来源 post 数",
    )
    assert_equal(
        empty_category_posts,
        EXPECTED_EMPTY_CATEGORY_POSTS,
        "category 为空列表 post 数",
    )
    assert_equal(
        empty_tag_posts,
        EXPECTED_EMPTY_TAG_POSTS,
        "post_tag 为空列表 post 数",
    )

    return {
        "split2_posts": split2_posts,
        "route_images": route_images,
        "complete_posts": complete_posts,
        "complete_images": complete_images,
        "incomplete_posts": incomplete_posts,
        "incomplete_images": incomplete_images,
        "missing_source_images": missing_source_images,
        "active_split2_images": active_images,
        "new_state_images": new_images,
        "completion_evidence_images": completion_images,
        "deliverable_posts": deliverable_posts,
        "deliverable_images": deliverable_images,
        "partial_posts_with_cut": partial_posts,
        "blocked_images": blocked_images,
        "completion_evidence_missing_inventory": evidence_missing_inventory,
        "label_posts": label_posts,
        "label_source_posts": label_source_posts,
        "no_label_source_posts": no_label_source_posts,
        "empty_category_posts": empty_category_posts,
        "empty_tag_posts": empty_tag_posts,
    }


def write_main_parquet(
    connection: duckdb.DuckDBPyConnection,
    output_path: Path,
    base_url: str,
) -> None:
    """Write the six-column Parquet in stable post/image order."""
    normalized_base = normalize_r2_base_url(base_url)
    connection.execute(
        f"""
        COPY (
            SELECT
                e.post_id::VARCHAR AS post_id,
                e.image_name::VARCHAR AS image_name,
                e.image_index::INTEGER AS image_index,
                concat(
                    {sql_string(normalized_base)},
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
    """Write fail-closed and empty-label evidence."""
    posts_path = audit_dir / "split2_incomplete_posts_20260720.csv"
    images_path = audit_dir / "split2_incomplete_images_20260720.csv"
    labels_path = audit_dir / "split2_empty_label_posts_20260720.csv"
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
            INNER JOIN read_parquet({sql_string(routes_path)}) r USING (post_id)
            LEFT JOIN completion_evidence e
                ON r.post_id = e.post_id
                AND r.image_index = e.image_index
            GROUP BY
                p.post_id,
                p.route_image_count,
                p.missing_source_image_count
            ORDER BY try_cast(p.post_id AS BIGINT)
        )
        TO {sql_string(posts_path)}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    connection.execute(
        f"""
        COPY (
            SELECT
                l.post_id,
                len(l.category) AS category_count,
                len(l.post_tag) AS post_tag_count,
                l.no_label_source,
                count(*) AS image_count
            FROM post_label_lists l
            INNER JOIN deliverable_images d USING (post_id)
            WHERE len(l.category) = 0 OR len(l.post_tag) = 0
            GROUP BY
                l.post_id,
                l.category,
                l.post_tag,
                l.no_label_source
            ORDER BY try_cast(l.post_id AS BIGINT)
        )
        TO {sql_string(labels_path)}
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
                    WHEN e.in_active THEN 'protected_completed_before_split2'
                    WHEN e.in_new_state THEN 'split2_uploaded_state'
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
        TO {sql_string(images_path)}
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
        "no_label_source_posts": int(
            scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE no_label_source",
            )
        ),
        "no_label_source_images": int(
            scalar(
                connection,
                """
                SELECT count(*)
                FROM deliverable_images d
                INNER JOIN post_label_lists l USING (post_id)
                WHERE l.no_label_source
                """,
            )
        ),
        "empty_category_posts": int(
            scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE len(category) = 0",
            )
        ),
        "empty_category_images": int(
            scalar(
                connection,
                """
                SELECT count(*)
                FROM deliverable_images d
                INNER JOIN post_label_lists l USING (post_id)
                WHERE len(l.category) = 0
                """,
            )
        ),
        "empty_tag_posts": int(
            scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE len(post_tag) = 0",
            )
        ),
        "empty_tag_images": int(
            scalar(
                connection,
                """
                SELECT count(*)
                FROM deliverable_images d
                INNER JOIN post_label_lists l USING (post_id)
                WHERE len(l.post_tag) = 0
                """,
            )
        ),
    }
    counts["not_confirmed_images"] = (
        counts["incomplete_images"]
        - counts["protected_completed_images"]
        - counts["new_state_images"]
    )
    assert_equal(counts["incomplete_posts"], EXPECTED_INCOMPLETE_POSTS, "审计 post")
    assert_equal(counts["incomplete_images"], EXPECTED_INCOMPLETE_IMAGES, "审计 image")
    assert_equal(
        counts["not_confirmed_images"],
        EXPECTED_BLOCKED_IMAGES,
        "未确认 image",
    )
    assert_equal(
        counts["partial_posts_in_main"],
        EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "部分进入主表 post",
    )
    assert_equal(
        counts["no_label_source_posts"],
        EXPECTED_NO_LABEL_SOURCE_POSTS,
        "无标签来源 post",
    )
    assert_equal(
        counts["no_label_source_images"],
        EXPECTED_NO_LABEL_SOURCE_IMAGES,
        "无标签来源 image",
    )
    assert_equal(
        counts["empty_category_posts"],
        EXPECTED_EMPTY_CATEGORY_POSTS,
        "空 category post",
    )
    assert_equal(
        counts["empty_category_images"],
        EXPECTED_EMPTY_CATEGORY_IMAGES,
        "空 category image",
    )
    assert_equal(
        counts["empty_tag_posts"],
        EXPECTED_EMPTY_TAG_POSTS,
        "空 post_tag post",
    )
    assert_equal(
        counts["empty_tag_images"],
        EXPECTED_EMPTY_TAG_IMAGES,
        "空 post_tag image",
    )
    return counts


def validate_main(
    connection: duckdb.DuckDBPyConnection,
    main_path: Path,
    base_url: str,
) -> dict[str, object]:
    """Validate schema, identity, URL, labels, and completion evidence."""
    schema = pq.ParquetFile(main_path).schema_arrow
    expected_names = [
        "post_id",
        "image_name",
        "image_index",
        "url",
        "category",
        "post_tag",
    ]
    expected_types = [
        pa.string(),
        pa.string(),
        pa.int32(),
        pa.string(),
        pa.list_(pa.string()),
        pa.list_(pa.string()),
    ]
    schema_names_match = schema.names == expected_names
    schema_types_match = list(schema.types) == expected_types
    main_sql = f"read_parquet({sql_string(main_path)})"
    normalized_base = normalize_r2_base_url(base_url)
    checks: dict[str, object] = {
        "schema_names_match": schema_names_match,
        "schema_types_match": schema_types_match,
        "row_count": int(scalar(connection, f"SELECT count(*) FROM {main_sql}")),
        "post_count": int(
            scalar(connection, f"SELECT count(DISTINCT post_id) FROM {main_sql}")
        ),
        "unique_identity_count": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM (
                    SELECT DISTINCT post_id, image_index FROM {main_sql}
                )
                """,
            )
        ),
        "unique_url_count": int(
            scalar(connection, f"SELECT count(DISTINCT url) FROM {main_sql}")
        ),
        "null_or_blank_core_rows": int(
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
        ),
        "null_label_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM {main_sql}
                WHERE category IS NULL OR post_tag IS NULL
                """,
            )
        ),
        "empty_category_rows": int(
            scalar(
                connection,
                f"SELECT count(*) FROM {main_sql} WHERE len(category) = 0",
            )
        ),
        "empty_post_tag_rows": int(
            scalar(
                connection,
                f"SELECT count(*) FROM {main_sql} WHERE len(post_tag) = 0",
            )
        ),
        "invalid_cut_url_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM {main_sql}
                WHERE url <> concat(
                    {sql_string(normalized_base)},
                    'cut/',
                    post_id,
                    '/',
                    image_index::VARCHAR,
                    '.webp'
                )
                """,
            )
        ),
        "main_missing_expected_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM deliverable_images e
                LEFT JOIN {main_sql} m USING (post_id, image_index)
                WHERE m.post_id IS NULL
                """,
            )
        ),
        "main_extra_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM {main_sql} m
                LEFT JOIN deliverable_images e USING (post_id, image_index)
                WHERE e.post_id IS NULL
                """,
            )
        ),
        "main_missing_completion_evidence_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM {main_sql} m
                LEFT JOIN completion_evidence e USING (post_id, image_index)
                WHERE e.post_id IS NULL
                """,
            )
        ),
        "label_mismatch_rows": int(
            scalar(
                connection,
                f"""
                SELECT count(*)
                FROM {main_sql} m
                INNER JOIN post_label_lists l USING (post_id)
                WHERE m.category <> l.category OR m.post_tag <> l.post_tag
                """,
            )
        ),
        "image_name_fallback_from_actual_r2_name": int(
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
        ),
        "image_name_synthetic_fallback": int(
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
        ),
    }
    expected_zero = [
        "null_or_blank_core_rows",
        "null_label_rows",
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
        and checks["row_count"] == EXPECTED_DELIVERABLE_IMAGES
        and checks["post_count"] == EXPECTED_DELIVERABLE_POSTS
        and checks["unique_identity_count"] == EXPECTED_DELIVERABLE_IMAGES
        and checks["unique_url_count"] == EXPECTED_DELIVERABLE_IMAGES
        and checks["empty_category_rows"] == EXPECTED_EMPTY_CATEGORY_IMAGES
        and checks["empty_post_tag_rows"] == EXPECTED_EMPTY_TAG_IMAGES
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
    """Write compact preview files and DuckDB opening SQL."""
    main_sql = f"read_parquet({sql_string(main_path)})"
    connection.execute(
        f"""
        COPY (
            SELECT * FROM {main_sql}
            ORDER BY try_cast(post_id AS BIGINT), image_index
            LIMIT 20
        )
        TO {sql_string(staging_dir / "sample_head20.csv")}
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
        TO {sql_string(staging_dir / "sample_random100.csv")}
        (FORMAT CSV, HEADER TRUE)
        """
    )
    (staging_dir / "open_with_duckdb.sql").write_text(
        "CREATE OR REPLACE VIEW pornpics_split2_cut_images AS\n"
        f"SELECT * FROM read_parquet('{MAIN_FILE_NAME}');\n\n"
        "SELECT * FROM pornpics_split2_cut_images LIMIT 10;\n",
        encoding="utf-8",
    )


def write_delivery_docs(
    staging_dir: Path,
    *,
    build_counts: dict[str, int],
    audit_counts: dict[str, int],
    validation: dict[str, object],
    inventory_dir: Path,
    handoff_dir: Path,
    base_url: str,
) -> None:
    """Write Chinese-first documentation matching the split1 package style."""
    normalized_base = normalize_r2_base_url(base_url)
    readme = f"""# PornPics split2 有 cut 记录图片清单

主交付文件：`{MAIN_FILE_NAME}`

## 两层统计口径

### 1. 当前实际 split2 全图层

- split2 原始 post：{EXPECTED_SPLIT2_POSTS:,}
- split2 原始 image identity：{EXPECTED_ROUTE_IMAGES:,}
- 路由完整 post：{EXPECTED_COMPLETE_POSTS:,}
- 路由完整 post 图片：{EXPECTED_COMPLETE_IMAGES:,}
- 路由不完整 post：{EXPECTED_INCOMPLETE_POSTS:,}
- 路由不完整 post 图片：{EXPECTED_INCOMPLETE_IMAGES:,}
- 实际缺 HTTP 200 URL 的图片：{EXPECTED_MISSING_SOURCE_IMAGES:,}

### 2. cut-record 主交付层

- 主表图片：{EXPECTED_DELIVERABLE_IMAGES:,}
- 主表 post：{EXPECTED_DELIVERABLE_POSTS:,}
- 本轮 split2 uploaded state：{build_counts["new_state_images"]:,}
- split2 命中的旧 completed manifest：{build_counts["active_split2_images"]:,}
- 不进入主表的未确认图片：{audit_counts["not_confirmed_images"]:,}

主表按图片 identity 判断：只有 `(post_id,image_index)` 命中旧 completed
manifest 或 split2 本轮 uploaded state 才进入。65 个路由不完整 post 没有
任何 cut 完成证据，其 1,278 张图片均不构造伪完成 URL。

## 主表字段

`post_id, image_name, image_index, url, category, post_tag`

- `post_id`：PornPics post ID，string。
- `image_name`：metadata inventory 原始图片名；为空时使用同一 inventory
  的实际 R2 图片名补齐。
- `image_index`：原始图片索引，int32，不重新编号。
- `url`：固定为
  `{normalized_base}cut/{{post_id}}/{{image_index}}.webp`。
- `category`：{CANONICAL_LABEL_CONTRACT}中的 category，`list<string>`。
- `post_tag`：{CANONICAL_LABEL_CONTRACT}中的 tag，`list<string>`。

空标签保留为类型稳定的空列表，而不是丢弃已完成图片：23 个 post 的
`category=[]`，68,005 个 post 的 `post_tag=[]`。其中 19 个 post 在
inventory 中 category/tag 都为空，对应 370 张图；明细见
`_internal_audit/split2_empty_label_posts_20260720.csv`。

不包含 title、description、原始图片 URL、Gemini target 标签或运行状态字段。

## 来源

- split2 执行结果：`{handoff_dir}`
- metadata inventory：`{inventory_dir}`
- URL base：`{normalized_base}`

## 完成证据

- 本轮 split2 uploaded state：{build_counts["new_state_images"]:,} 张。
- split2 命中的旧 completed manifest：{build_counts["active_split2_images"]:,} 张。
- 完成证据并集：{build_counts["completion_evidence_images"]:,} 张。
- 主表缺完成证据：{validation["main_missing_completion_evidence_rows"]}。

## 打开

```sql
.read open_with_duckdb.sql
SELECT * FROM pornpics_split2_cut_images LIMIT 10;
```
"""
    (staging_dir / "README.md").write_text(readme, encoding="utf-8")

    schema = f"""# Schema

## `{MAIN_FILE_NAME}`

粒度：当前 split2 中一张有 uploaded state 或旧 completed manifest 记录的图片。

| Column | Parquet type | Meaning |
|---|---|---|
| `post_id` | `string` | PornPics post/gallery ID。 |
| `image_name` | `string` | metadata inventory 图片名。 |
| `image_index` | `int32` | 原始图片索引，不重新编号。 |
| `url` | `string` | `{normalized_base}cut/{{post_id}}/{{image_index}}.webp`。 |
| `category` | `list<string>` | {CANONICAL_LABEL_CONTRACT}中的 category；无值时为 `[]`。 |
| `post_tag` | `list<string>` | {CANONICAL_LABEL_CONTRACT}中的 tag；无值时为 `[]`。 |
"""
    (staging_dir / "SCHEMA.md").write_text(schema, encoding="utf-8")

    logic = f"""# Split2 cut-record 图片选择逻辑（2026-07-20）

1. 当前 split2 边界是 {EXPECTED_SPLIT2_POSTS:,} 个 post、
   {EXPECTED_ROUTE_IMAGES:,} 个 `(post_id,image_index)`。
2. 每个主表 identity 必须命中 active completed manifest 或四节点 split2
   uploaded state。
3. active completed manifest 在 split2 中命中 {EXPECTED_ACTIVE_IMAGES:,} 张；
   split2 uploaded state 为 {EXPECTED_NEW_STATE_IMAGES:,} 张。
4. 主表为两类完成证据的无冲突并集，共
   {EXPECTED_DELIVERABLE_IMAGES:,} 张、{EXPECTED_DELIVERABLE_POSTS:,} 个 post。
5. 65 个路由不完整 post 共 1,278 张，全部没有 cut 完成证据，不进入主表。
6. URL 只对有完成证据的 identity 构造：
   `{normalized_base}cut/{{post_id}}/{{image_index}}.webp`。
7. category/tag 只取 full metadata inventory 的
   `post_labels.normalized_label`：对源 `label_value` 执行
   `lower(trim(label_value))` 后按 post 去重、排序；不合并 Gemini target 标签；
   源标签无值时保留为 `[]`，不因此删除已完成图片。
"""
    (staging_dir / "selection_and_completion_logic_20260720.md").write_text(
        logic,
        encoding="utf-8",
    )

    with (staging_dir / "selection_summary_20260720.csv").open(
        "w",
        encoding="utf-8",
        newline="",
    ) as handle:
        writer = csv.writer(handle)
        writer.writerow(["scope", "posts", "images", "included_in_main"])
        writer.writerow(
            ["split2 input", EXPECTED_SPLIT2_POSTS, EXPECTED_ROUTE_IMAGES, "boundary"]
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
                "no",
            ]
        )
        writer.writerow(
            [
                "active completed manifest in split2",
                "",
                EXPECTED_ACTIVE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "split2 uploaded state",
                EXPECTED_DELIVERABLE_POSTS,
                EXPECTED_NEW_STATE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "all images with cut record",
                EXPECTED_DELIVERABLE_POSTS,
                EXPECTED_DELIVERABLE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "incomplete-post not confirmed images",
                EXPECTED_INCOMPLETE_POSTS,
                EXPECTED_BLOCKED_IMAGES,
                "no",
            ]
        )


def build_manifest(
    staging_dir: Path,
    context: dict[str, object],
) -> dict[str, object]:
    """Hash every package file except the manifest itself."""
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
            "one split2 image with uploaded-state or active-completed-manifest evidence"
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


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--handoff-dir", type=Path, default=DEFAULT_HANDOFF)
    parser.add_argument("--inventory-dir", type=Path, default=DEFAULT_INVENTORY)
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

    LOGGER.info("开始构建 split2 裁切图片交付")
    LOGGER.info("公开 URL base: %s", normalize_r2_base_url(args.r2_base_url))
    state_path = args.work_dir / "split2_uploaded_state_evidence.parquet"
    state_metadata = args.work_dir / "split2_uploaded_state_evidence.manifest.json"
    state_summary = prepare_uploaded_state_evidence(
        archives,
        state_path,
        state_metadata,
        expected_rows=EXPECTED_NEW_STATE_IMAGES,
    )

    database_path = args.work_dir / "split2_cut_delivery_build.duckdb"
    connection = connect_duckdb(database_path, args.work_dir / "duckdb_tmp")
    try:
        build_counts = create_relations(
            connection,
            post_id_files=post_id_files,
            routes_path=args.routes_parquet,
            completed_manifest_path=args.completed_manifest_parquet,
            state_evidence_path=state_path,
            inventory_dir=args.inventory_dir,
        )
        main_path = staging_dir / MAIN_FILE_NAME
        write_main_parquet(connection, main_path, args.r2_base_url)
        audit_counts = write_internal_audit(
            connection,
            audit_dir,
            routes_path=args.routes_parquet,
        )
        validation = validate_main(
            connection,
            main_path=main_path,
            base_url=args.r2_base_url,
        )
        write_samples_and_sql(connection, staging_dir, main_path)
        write_delivery_docs(
            staging_dir,
            build_counts=build_counts,
            audit_counts=audit_counts,
            validation=validation,
            inventory_dir=args.inventory_dir,
            handoff_dir=args.handoff_dir,
            base_url=args.r2_base_url,
        )
        validation_payload = {
            "generated_at_utc": utc_now(),
            "status": validation["status"],
            "main": validation,
            "build_counts": build_counts,
            "incomplete_audit": audit_counts,
            "source_validation": {
                "active_completed_manifest_rows": EXPECTED_ACTIVE_MANIFEST_ROWS,
                "active_completed_manifest_sha256": (EXPECTED_ACTIVE_MANIFEST_SHA256),
                "routes_sha256": EXPECTED_ROUTES_SHA256,
                "uploaded_state_rows": state_summary["rows"],
                "public_base_url": normalize_r2_base_url(args.r2_base_url),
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
            {
                "split2_posts": EXPECTED_SPLIT2_POSTS,
                "split2_route_images": EXPECTED_ROUTE_IMAGES,
                "main_posts": EXPECTED_DELIVERABLE_POSTS,
                "main_images": EXPECTED_DELIVERABLE_IMAGES,
                "complete_posts": EXPECTED_COMPLETE_POSTS,
                "complete_post_images": EXPECTED_COMPLETE_IMAGES,
                "partial_posts_with_cut": EXPECTED_PARTIAL_POSTS_WITH_CUT,
                "incomplete_posts": EXPECTED_INCOMPLETE_POSTS,
                "incomplete_images": EXPECTED_INCOMPLETE_IMAGES,
                "blocked_images_without_cut_record": EXPECTED_BLOCKED_IMAGES,
                "no_label_source_posts": EXPECTED_NO_LABEL_SOURCE_POSTS,
                "no_label_source_images": EXPECTED_NO_LABEL_SOURCE_IMAGES,
                "empty_category_posts": EXPECTED_EMPTY_CATEGORY_POSTS,
                "empty_category_images": EXPECTED_EMPTY_CATEGORY_IMAGES,
                "empty_tag_posts": EXPECTED_EMPTY_TAG_POSTS,
                "empty_tag_images": EXPECTED_EMPTY_TAG_IMAGES,
                "r2_bucket": "pornpics-cropped-v1",
                "r2_key_schema": "cut/{post_id}/{image_index}.webp",
                "public_base_url": normalize_r2_base_url(args.r2_base_url),
                "metadata_inventory": str(args.inventory_dir),
                "split2_handoff": str(args.handoff_dir),
            },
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
