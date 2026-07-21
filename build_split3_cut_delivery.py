#!/usr/bin/env python3
"""Build the verified split3 cropped-image delivery package."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import uuid
from pathlib import Path

import pyarrow.parquet as pq

import build_split2_cut_delivery as base
from build_split1_cut_delivery import (
    CANONICAL_LABEL_CONTRACT,
    _archive_manifest_path,
    prepare_uploaded_state_evidence,
    require_new_output_path,
    sha256_file,
    sql_string,
)


LOGGER = logging.getLogger("split3_cut_delivery")

DEFAULT_REPO = Path(r"F:\mikomiko\cut-codex-r2-audit")
DEFAULT_HANDOFF = DEFAULT_REPO / "output" / "split3_execution_handoff_20260720T1643Z"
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
DEFAULT_OUTPUT = Path(r"F:\mikomiko\2.5数据标注\输入名单\pornpics\split3_20260720")
DEFAULT_WORK = DEFAULT_REPO / "output" / "split3_delivery_build_20260720" / "work"
DEFAULT_R2_BASE_URL = (
    "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
)

MAIN_FILE_NAME = "pornpics_split3_cut_record_images_20260720.parquet"
PHASE = "split_3_remaining"
NODES = ("node32", "node16", "node8a", "node8b")

EXPECTED_SPLIT3_POSTS = 509_917
EXPECTED_ROUTE_IMAGES = 8_825_645
EXPECTED_COMPLETE_POSTS = 509_858
EXPECTED_COMPLETE_IMAGES = 8_824_554
EXPECTED_INCOMPLETE_POSTS = 59
EXPECTED_INCOMPLETE_IMAGES = 1_091
EXPECTED_MISSING_SOURCE_IMAGES = 68
EXPECTED_ACTIVE_IMAGES = 3_527_930
EXPECTED_NEW_STATE_IMAGES = 5_297_263
EXPECTED_DELIVERABLE_POSTS = 509_895
EXPECTED_DELIVERABLE_IMAGES = 8_825_193
EXPECTED_PARTIAL_POSTS_WITH_CUT = 37
EXPECTED_BLOCKED_IMAGES = 452
EXPECTED_LABEL_SOURCE_POSTS = 508_814
EXPECTED_NO_LABEL_SOURCE_POSTS = 1_081
EXPECTED_NO_LABEL_SOURCE_IMAGES = 21_511
EXPECTED_EMPTY_CATEGORY_POSTS = 1_121
EXPECTED_EMPTY_CATEGORY_IMAGES = 22_294
EXPECTED_EMPTY_TAG_POSTS = 162_961
EXPECTED_EMPTY_TAG_IMAGES = 2_853_396
EXPECTED_ACTIVE_MANIFEST_ROWS = 7_234_690
EXPECTED_ACTIVE_MANIFEST_SHA256 = (
    "494379bd29fc43bbb79de48709fc271ea4b186186fbf8870479e013136748208"
)
EXPECTED_ROUTES_SHA256 = (
    "23ba836ad28504d261788a3c4b39aed712b3d42fe559e2eea549b0dade5a835e"
)


def configure_base_module() -> None:
    """Configure the validated split2 implementation for split3 relations."""
    base.LOGGER = LOGGER
    base.DEFAULT_R2_BASE_URL = DEFAULT_R2_BASE_URL
    base.MAIN_FILE_NAME = MAIN_FILE_NAME
    base.PHASE = PHASE
    base.NODES = NODES
    base.EXPECTED_SPLIT2_POSTS = EXPECTED_SPLIT3_POSTS
    base.EXPECTED_ROUTE_IMAGES = EXPECTED_ROUTE_IMAGES
    base.EXPECTED_COMPLETE_POSTS = EXPECTED_COMPLETE_POSTS
    base.EXPECTED_COMPLETE_IMAGES = EXPECTED_COMPLETE_IMAGES
    base.EXPECTED_INCOMPLETE_POSTS = EXPECTED_INCOMPLETE_POSTS
    base.EXPECTED_INCOMPLETE_IMAGES = EXPECTED_INCOMPLETE_IMAGES
    base.EXPECTED_MISSING_SOURCE_IMAGES = EXPECTED_MISSING_SOURCE_IMAGES
    base.EXPECTED_ACTIVE_IMAGES = EXPECTED_ACTIVE_IMAGES
    base.EXPECTED_NEW_STATE_IMAGES = EXPECTED_NEW_STATE_IMAGES
    base.EXPECTED_DELIVERABLE_POSTS = EXPECTED_DELIVERABLE_POSTS
    base.EXPECTED_DELIVERABLE_IMAGES = EXPECTED_DELIVERABLE_IMAGES
    base.EXPECTED_PARTIAL_POSTS_WITH_CUT = EXPECTED_PARTIAL_POSTS_WITH_CUT
    base.EXPECTED_BLOCKED_IMAGES = EXPECTED_BLOCKED_IMAGES
    base.EXPECTED_LABEL_SOURCE_POSTS = EXPECTED_LABEL_SOURCE_POSTS
    base.EXPECTED_NO_LABEL_SOURCE_POSTS = EXPECTED_NO_LABEL_SOURCE_POSTS
    base.EXPECTED_NO_LABEL_SOURCE_IMAGES = EXPECTED_NO_LABEL_SOURCE_IMAGES
    base.EXPECTED_EMPTY_CATEGORY_POSTS = EXPECTED_EMPTY_CATEGORY_POSTS
    base.EXPECTED_EMPTY_CATEGORY_IMAGES = EXPECTED_EMPTY_CATEGORY_IMAGES
    base.EXPECTED_EMPTY_TAG_POSTS = EXPECTED_EMPTY_TAG_POSTS
    base.EXPECTED_EMPTY_TAG_IMAGES = EXPECTED_EMPTY_TAG_IMAGES
    base.EXPECTED_ACTIVE_MANIFEST_ROWS = EXPECTED_ACTIVE_MANIFEST_ROWS
    base.EXPECTED_ACTIVE_MANIFEST_SHA256 = EXPECTED_ACTIVE_MANIFEST_SHA256
    base.EXPECTED_ROUTES_SHA256 = EXPECTED_ROUTES_SHA256


def validate_inputs(args: argparse.Namespace) -> tuple[list[Path], list[Path]]:
    """Validate immutable split3 sources and refuse destination overwrite."""
    required = [
        args.handoff_dir,
        args.inventory_dir,
        args.routes_parquet,
        args.completed_manifest_parquet,
        args.inventory_dir / "images.parquet",
        args.inventory_dir / "image_actual_r2_url.parquet",
        args.inventory_dir / "post_labels.parquet",
        args.handoff_dir / "handoff_summary.json",
    ]
    for path in required:
        if not path.exists():
            raise FileNotFoundError(path)

    handoff_summary = json.loads(
        (args.handoff_dir / "handoff_summary.json").read_text(encoding="utf-8")
    )
    if handoff_summary["totals"]["unresolved_unexpected_failures"] != 0:
        raise RuntimeError("split3 handoff 仍有未解决非预期失败")
    if handoff_summary["totals"]["uploaded_state_rows"] != EXPECTED_NEW_STATE_IMAGES:
        raise RuntimeError("split3 handoff uploaded state 行数不符")

    list_root = args.handoff_dir / "lists" / "input" / "four_node_shards_v2" / PHASE
    post_id_files = [list_root / node / "post_ids.txt" for node in NODES]
    for path in post_id_files:
        if not path.is_file():
            raise FileNotFoundError(path)

    archives = sorted(args.handoff_dir.glob("split_3_*_v2_complete.tar.zst"))
    base.assert_equal(len(archives), 4, "split3 完整归档数")
    for archive in archives:
        manifest_path = _archive_manifest_path(archive)
        if not manifest_path.is_file():
            raise FileNotFoundError(manifest_path)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        base.assert_equal(
            archive.stat().st_size,
            int(manifest["archive"]["bytes"]),
            f"{archive.name} 字节数",
        )
        base.assert_equal(
            sha256_file(archive),
            manifest["archive"]["sha256"],
            f"{archive.name} SHA-256",
        )
        base.assert_equal(
            manifest["failures"]["unresolved_unexpected_failures"],
            0,
            f"{archive.name} 未解决失败",
        )
        base.assert_equal(
            manifest["retry_audit"]["safe"],
            True,
            f"{archive.name} 补跑审计",
        )

    base.assert_equal(
        pq.ParquetFile(args.completed_manifest_parquet).metadata.num_rows,
        EXPECTED_ACTIVE_MANIFEST_ROWS,
        "active completed manifest 行数",
    )
    base.assert_equal(
        sha256_file(args.completed_manifest_parquet),
        EXPECTED_ACTIVE_MANIFEST_SHA256,
        "active completed manifest SHA-256",
    )
    base.assert_equal(
        sha256_file(args.routes_parquet),
        EXPECTED_ROUTES_SHA256,
        "逐图路由 SHA-256",
    )
    base.normalize_r2_base_url(args.r2_base_url)
    require_new_output_path(args.output_dir)
    return post_id_files, archives


def normalize_build_counts(counts: dict[str, int]) -> dict[str, int]:
    """Rename inherited internal split2 labels to reader-facing split3 labels."""
    normalized = dict(counts)
    normalized["split3_posts"] = normalized.pop("split2_posts")
    normalized["active_split3_images"] = normalized.pop("active_split2_images")
    return normalized


def write_internal_audit(
    connection: base.duckdb.DuckDBPyConnection,
    audit_dir: Path,
    routes_path: Path,
) -> dict[str, int]:
    """Write split3 fail-closed and empty-label evidence."""
    posts_path = audit_dir / "split3_incomplete_posts_20260720.csv"
    images_path = audit_dir / "split3_incomplete_images_20260720.csv"
    labels_path = audit_dir / "split3_empty_label_posts_20260720.csv"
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
                    WHEN e.in_active THEN 'protected_completed_before_split3'
                    WHEN e.in_new_state THEN 'split3_uploaded_state'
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
            base.scalar(connection, "SELECT count(*) FROM incomplete_posts")
        ),
        "incomplete_images": int(
            base.scalar(
                connection,
                "SELECT sum(route_image_count) FROM incomplete_posts",
            )
        ),
        "protected_completed_images": int(
            base.scalar(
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
            base.scalar(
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
            base.scalar(
                connection,
                """
                SELECT count(DISTINCT e.post_id)
                FROM completion_evidence e
                INNER JOIN incomplete_posts p USING (post_id)
                """,
            )
        ),
        "no_label_source_posts": int(
            base.scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE no_label_source",
            )
        ),
        "no_label_source_images": int(
            base.scalar(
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
            base.scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE len(category) = 0",
            )
        ),
        "empty_category_images": int(
            base.scalar(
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
            base.scalar(
                connection,
                "SELECT count(*) FROM post_label_lists WHERE len(post_tag) = 0",
            )
        ),
        "empty_tag_images": int(
            base.scalar(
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
    expected = {
        "incomplete_posts": EXPECTED_INCOMPLETE_POSTS,
        "incomplete_images": EXPECTED_INCOMPLETE_IMAGES,
        "not_confirmed_images": EXPECTED_BLOCKED_IMAGES,
        "partial_posts_in_main": EXPECTED_PARTIAL_POSTS_WITH_CUT,
        "no_label_source_posts": EXPECTED_NO_LABEL_SOURCE_POSTS,
        "no_label_source_images": EXPECTED_NO_LABEL_SOURCE_IMAGES,
        "empty_category_posts": EXPECTED_EMPTY_CATEGORY_POSTS,
        "empty_category_images": EXPECTED_EMPTY_CATEGORY_IMAGES,
        "empty_tag_posts": EXPECTED_EMPTY_TAG_POSTS,
        "empty_tag_images": EXPECTED_EMPTY_TAG_IMAGES,
    }
    for key, expected_value in expected.items():
        base.assert_equal(counts[key], expected_value, f"split3 {key}")
    return counts


def write_samples_and_sql(
    connection: base.duckdb.DuckDBPyConnection,
    staging_dir: Path,
    main_path: Path,
) -> None:
    """Write compact previews and the split3 DuckDB opening SQL."""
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
        "CREATE OR REPLACE VIEW pornpics_split3_cut_images AS\n"
        f"SELECT * FROM read_parquet('{MAIN_FILE_NAME}');\n\n"
        "SELECT * FROM pornpics_split3_cut_images LIMIT 10;\n",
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
    """Write Chinese-first split3 documentation matching split1/split2."""
    normalized_base = base.normalize_r2_base_url(base_url)
    readme = f"""# PornPics split3 有 cut 记录图片清单

主交付文件：`{MAIN_FILE_NAME}`

## 两层统计口径

### 1. 当前实际 split3 全图层

- split3 原始 post：{EXPECTED_SPLIT3_POSTS:,}
- split3 原始 image identity：{EXPECTED_ROUTE_IMAGES:,}
- 路由完整 post：{EXPECTED_COMPLETE_POSTS:,}
- 路由完整 post 图片：{EXPECTED_COMPLETE_IMAGES:,}
- 路由不完整 post：{EXPECTED_INCOMPLETE_POSTS:,}
- 路由不完整 post 图片：{EXPECTED_INCOMPLETE_IMAGES:,}
- 实际缺 HTTP 200 URL 的图片：{EXPECTED_MISSING_SOURCE_IMAGES:,}

### 2. cut-record 主交付层

- 主表图片：{EXPECTED_DELIVERABLE_IMAGES:,}
- 主表 post：{EXPECTED_DELIVERABLE_POSTS:,}
- 本轮 split3 uploaded state：{build_counts["new_state_images"]:,}
- split3 命中的旧 completed manifest：{build_counts["active_split3_images"]:,}
- 有部分旧 cut 记录的路由不完整 post：
  {EXPECTED_PARTIAL_POSTS_WITH_CUT:,}
- 不进入主表的未确认图片：{audit_counts["not_confirmed_images"]:,}

主表按图片 identity 判断：只有 `(post_id,image_index)` 命中旧 completed
manifest 或 split3 本轮 uploaded state 才进入。路由不完整 post 中已有旧
cut 记录的 {audit_counts["protected_completed_images"]:,} 张图片继续进入
主表，其余 {audit_counts["not_confirmed_images"]:,} 张不构造伪完成 URL。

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

空标签保留为类型稳定的空列表，而不是丢弃已完成图片：
{EXPECTED_EMPTY_CATEGORY_POSTS:,} 个 post 的 `category=[]`，
{EXPECTED_EMPTY_TAG_POSTS:,} 个 post 的 `post_tag=[]`。其中
{EXPECTED_NO_LABEL_SOURCE_POSTS:,} 个 post 在 inventory 中 category/tag
都为空，对应 {EXPECTED_NO_LABEL_SOURCE_IMAGES:,} 张图；明细见
`_internal_audit/split3_empty_label_posts_20260720.csv`。

不包含 title、description、原始图片 URL、Gemini target 标签或运行状态字段。

## 来源

- split3 执行结果：`{handoff_dir}`
- metadata inventory：`{inventory_dir}`
- URL base：`{normalized_base}`

## 完成证据

- 本轮 split3 uploaded state：{build_counts["new_state_images"]:,} 张。
- split3 命中的旧 completed manifest：
  {build_counts["active_split3_images"]:,} 张。
- 完成证据并集：{build_counts["completion_evidence_images"]:,} 张。
- 主表缺完成证据：{validation["main_missing_completion_evidence_rows"]}。

## 打开

```sql
.read open_with_duckdb.sql
SELECT * FROM pornpics_split3_cut_images LIMIT 10;
```
"""
    (staging_dir / "README.md").write_text(readme, encoding="utf-8")

    schema = f"""# Schema

## `{MAIN_FILE_NAME}`

粒度：当前 split3 中一张有 uploaded state 或旧 completed manifest 记录的图片。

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

    logic = f"""# Split3 cut-record 图片选择逻辑（2026-07-20）

1. 当前 split3 边界是 {EXPECTED_SPLIT3_POSTS:,} 个 post、
   {EXPECTED_ROUTE_IMAGES:,} 个 `(post_id,image_index)`。
2. 每个主表 identity 必须命中 active completed manifest 或四节点 split3
   uploaded state。
3. active completed manifest 在 split3 中命中 {EXPECTED_ACTIVE_IMAGES:,} 张；
   split3 uploaded state 为 {EXPECTED_NEW_STATE_IMAGES:,} 张。
4. 两类证据交集为 0，完成证据并集共
   {EXPECTED_DELIVERABLE_IMAGES:,} 张、{EXPECTED_DELIVERABLE_POSTS:,} 个 post。
5. {EXPECTED_INCOMPLETE_POSTS:,} 个路由不完整 post 共
   {EXPECTED_INCOMPLETE_IMAGES:,} 张，其中 {audit_counts["protected_completed_images"]:,}
   张有旧 cut 证据并保留，其余 {EXPECTED_BLOCKED_IMAGES:,} 张不进入主表。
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
            ["split3 input", EXPECTED_SPLIT3_POSTS, EXPECTED_ROUTE_IMAGES, "boundary"]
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
                "active completed manifest in split3",
                "",
                EXPECTED_ACTIVE_IMAGES,
                "yes",
            ]
        )
        writer.writerow(
            [
                "split3 uploaded state",
                EXPECTED_COMPLETE_POSTS,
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
                "incomplete-post protected old cut images",
                EXPECTED_PARTIAL_POSTS_WITH_CUT,
                audit_counts["protected_completed_images"],
                "yes",
            ]
        )
        writer.writerow(
            [
                "incomplete-post not confirmed images",
                EXPECTED_INCOMPLETE_POSTS - EXPECTED_PARTIAL_POSTS_WITH_CUT,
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
        "created_at_utc": base.utc_now(),
        "dataset": MAIN_FILE_NAME,
        "grain": (
            "one split3 image with uploaded-state or active-completed-manifest evidence"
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
    configure_base_module()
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
    base.setup_logging(audit_dir / "build.log")

    LOGGER.info("开始构建 split3 裁切图片交付")
    LOGGER.info("公开 URL base: %s", base.normalize_r2_base_url(args.r2_base_url))
    state_path = args.work_dir / "split3_uploaded_state_evidence.parquet"
    state_metadata = args.work_dir / "split3_uploaded_state_evidence.manifest.json"
    state_summary = prepare_uploaded_state_evidence(
        archives,
        state_path,
        state_metadata,
        expected_rows=EXPECTED_NEW_STATE_IMAGES,
    )

    database_path = args.work_dir / "split3_cut_delivery_build.duckdb"
    connection = base.connect_duckdb(database_path, args.work_dir / "duckdb_tmp")
    try:
        build_counts = normalize_build_counts(
            base.create_relations(
                connection,
                post_id_files=post_id_files,
                routes_path=args.routes_parquet,
                completed_manifest_path=args.completed_manifest_parquet,
                state_evidence_path=state_path,
                inventory_dir=args.inventory_dir,
            )
        )
        main_path = staging_dir / MAIN_FILE_NAME
        base.write_main_parquet(connection, main_path, args.r2_base_url)
        audit_counts = write_internal_audit(
            connection,
            audit_dir,
            routes_path=args.routes_parquet,
        )
        validation = base.validate_main(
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
            "generated_at_utc": base.utc_now(),
            "status": validation["status"],
            "main": validation,
            "build_counts": build_counts,
            "incomplete_audit": audit_counts,
            "source_validation": {
                "active_completed_manifest_rows": EXPECTED_ACTIVE_MANIFEST_ROWS,
                "active_completed_manifest_sha256": EXPECTED_ACTIVE_MANIFEST_SHA256,
                "routes_sha256": EXPECTED_ROUTES_SHA256,
                "uploaded_state_rows": state_summary["rows"],
                "public_base_url": base.normalize_r2_base_url(args.r2_base_url),
            },
        }
        base.json_dump(staging_dir / "VALIDATION.json", validation_payload)
        base.json_dump(
            audit_dir / "completion_evidence_summary.json",
            {
                "generated_at_utc": base.utc_now(),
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
                "split3_posts": EXPECTED_SPLIT3_POSTS,
                "split3_route_images": EXPECTED_ROUTE_IMAGES,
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
                "public_base_url": base.normalize_r2_base_url(args.r2_base_url),
                "metadata_inventory": str(args.inventory_dir),
                "split3_handoff": str(args.handoff_dir),
            },
        )
        base.json_dump(staging_dir / "MANIFEST.json", manifest)
    finally:
        connection.close()

    logging.shutdown()
    if staging_dir != args.output_dir:
        os.rename(staging_dir, args.output_dir)
    print(f"交付完成: {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
