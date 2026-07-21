#!/usr/bin/env python3
"""Independently audit split1/2/3 deliveries against the canonical inventory."""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq


REPO = Path(r"F:\mikomiko\cut-codex-r2-audit")
INVENTORY = Path(
    r"F:\mikomiko\2.5数据收集\pornpics二次探索"
    r"\out\pornpics_full_metadata_inventory_20260715"
)
DELIVERY_ROOT = Path(r"F:\mikomiko\2.5数据标注\输入名单\pornpics")
OUTPUT = REPO / "output" / "split_delivery_authoritative_audit_20260721"
PUBLIC_BASE = "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"


@dataclass(frozen=True)
class SplitConfig:
    name: str
    handoff: str
    phase: str
    main_file: str


SPLITS = (
    SplitConfig(
        "split1",
        "split1_execution_handoff_20260720T0850Z",
        "split_1_first_batch_hits",
        "pornpics_split1_cut_record_images_20260720.parquet",
    ),
    SplitConfig(
        "split2",
        "split2_execution_handoff_20260720T1240Z",
        "split_2_multilingual_pornstars",
        "pornpics_split2_cut_record_images_20260720.parquet",
    ),
    SplitConfig(
        "split3",
        "split3_execution_handoff_20260720T1643Z",
        "split_3_remaining",
        "pornpics_split3_cut_record_images_20260720.parquet",
    ),
)


def sql_string(value: str | Path) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def fetch_dicts(
    connection: duckdb.DuckDBPyConnection, query: str
) -> list[dict[str, object]]:
    cursor = connection.execute(query)
    names = [item[0] for item in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def scalar(connection: duckdb.DuckDBPyConnection, query: str) -> int:
    return int(connection.execute(query).fetchone()[0])


def setup_relations(
    connection: duckdb.DuckDBPyConnection,
    inventory: Path,
    delivery_root: Path,
) -> None:
    post_selects: list[str] = []
    delivery_selects: list[str] = []
    state_selects: list[str] = []
    for split in SPLITS:
        post_root = (
            REPO
            / "output"
            / split.handoff
            / "lists"
            / "input"
            / "four_node_shards_v2"
            / split.phase
        )
        post_files = [post_root / node / "post_ids.txt" for node in (
            "node32",
            "node16",
            "node8a",
            "node8b",
        )]
        files_sql = ", ".join(sql_string(path) for path in post_files)
        post_selects.append(
            f"""
            SELECT {sql_string(split.name)} AS split, trim(column0) AS post_id
            FROM read_csv(
                [{files_sql}], header=false,
                columns={{'column0':'VARCHAR'}}, auto_detect=false
            )
            WHERE trim(column0) <> ''
            """
        )
        main_path = delivery_root / f"{split.name}_20260720" / split.main_file
        delivery_selects.append(
            f"SELECT {sql_string(split.name)} AS split, * "
            f"FROM read_parquet({sql_string(main_path)})"
        )
        state_path = (
            REPO
            / "output"
            / f"{split.name}_delivery_build_20260720"
            / "work"
            / f"{split.name}_uploaded_state_evidence.parquet"
        )
        state_selects.append(
            f"""
            SELECT {sql_string(split.name)} AS split, post_id,
                   image_index::INTEGER AS image_index, cut_key,
                   'uploaded_state' AS evidence_source
            FROM read_parquet({sql_string(state_path)})
            """
        )

    connection.execute(
        "CREATE TABLE raw_split_posts AS " + " UNION ALL ".join(post_selects)
    )
    connection.execute(
        """
        CREATE TABLE split_posts AS
        SELECT DISTINCT split, post_id FROM raw_split_posts
        """
    )
    connection.execute(
        "CREATE VIEW deliveries AS " + " UNION ALL ".join(delivery_selects)
    )
    connection.execute(
        "CREATE VIEW uploaded_states AS " + " UNION ALL ".join(state_selects)
    )

    connection.execute(
        f"""
        CREATE VIEW master_posts AS
        SELECT post_id::VARCHAR AS post_id, canonical_image_count,
               declared_image_count
        FROM read_parquet({sql_string(inventory / 'posts.parquet')})
        """
    )
    connection.execute(
        f"""
        CREATE VIEW master_images AS
        SELECT post_id::VARCHAR AS post_id, image_index, image_name,
               has_primary_r2_url, primary_r2_url, r2_url_status
        FROM read_parquet({sql_string(inventory / 'images.parquet')})
        """
    )
    connection.execute(
        f"""
        CREATE VIEW master_actual AS
        SELECT post_id::VARCHAR AS post_id, image_index, actual_r2_image_name,
               actual_r2_url, has_http_200_r2_url, actual_r2_url_status,
               actual_r2_http_status
        FROM read_parquet(
            {sql_string(inventory / 'image_actual_r2_url.parquet')}
        )
        """
    )
    connection.execute(
        f"""
        CREATE VIEW master_labels AS
        SELECT post_id::VARCHAR AS post_id, label_type, label_value,
               normalized_label
        FROM read_parquet({sql_string(inventory / 'post_labels.parquet')})
        WHERE label_type IN ('category', 'tag')
        """
    )
    active_path = (
        REPO
        / "output"
        / "split1_delivery_build_20260720"
        / "evidence"
        / "active_completed_manifest_v2.parquet"
    )
    connection.execute(
        f"""
        CREATE VIEW active_manifest AS
        SELECT post_id, image_index::INTEGER AS image_index,
               new_r2_key AS cut_key
        FROM read_parquet({sql_string(active_path)})
        """
    )


def materialize_audit_relations(connection: duckdb.DuckDBPyConnection) -> None:
    connection.execute(
        """
        CREATE TABLE selected_master_images AS
        SELECT
            sp.split,
            i.post_id,
            i.image_index,
            coalesce(
                nullif(trim(i.image_name), ''),
                nullif(trim(a.actual_r2_image_name), ''),
                i.image_index::VARCHAR || '.webp'
            ) AS expected_image_name,
            i.image_name AS inventory_image_name,
            a.actual_r2_image_name,
            a.actual_r2_url,
            coalesce(a.has_http_200_r2_url, false) AS has_http_200_r2_url,
            a.actual_r2_url_status,
            a.actual_r2_http_status
        FROM master_images i
        INNER JOIN split_posts sp USING (post_id)
        LEFT JOIN master_actual a USING (post_id, image_index)
        """
    )
    connection.execute(
        """
        CREATE TABLE raw_completion_evidence AS
        SELECT sp.split, a.post_id, a.image_index, a.cut_key,
               'active_completed_manifest' AS evidence_source
        FROM active_manifest a
        INNER JOIN split_posts sp USING (post_id)
        UNION ALL
        SELECT split, post_id, image_index, cut_key, evidence_source
        FROM uploaded_states
        """
    )
    connection.execute(
        """
        CREATE TABLE completion_evidence AS
        SELECT
            split,
            post_id,
            image_index,
            min(cut_key) AS cut_key,
            count(DISTINCT cut_key) AS key_version_count,
            bool_or(evidence_source = 'active_completed_manifest') AS in_active,
            bool_or(evidence_source = 'uploaded_state') AS in_state
        FROM raw_completion_evidence
        GROUP BY split, post_id, image_index
        """
    )
    connection.execute(
        """
        CREATE TABLE selected_label_lists AS
        WITH delivery_posts AS (
            SELECT DISTINCT split, post_id FROM deliveries
        ), aggregated AS (
            SELECT
                dp.split,
                dp.post_id,
                list_sort(
                    list(DISTINCT l.normalized_label)
                    FILTER (WHERE l.label_type = 'category')
                ) AS category,
                list_sort(
                    list(DISTINCT l.normalized_label)
                    FILTER (WHERE l.label_type = 'tag')
                ) AS post_tag,
                list_sort(
                    list(DISTINCT l.label_value)
                    FILTER (WHERE l.label_type = 'category')
                ) AS display_category,
                list_sort(
                    list(DISTINCT l.label_value)
                    FILTER (WHERE l.label_type = 'tag')
                ) AS display_tag
            FROM delivery_posts dp
            LEFT JOIN master_labels l USING (post_id)
            GROUP BY dp.split, dp.post_id
        )
        SELECT
            split,
            post_id,
            coalesce(category, []::VARCHAR[]) AS category,
            coalesce(post_tag, []::VARCHAR[]) AS post_tag,
            coalesce(display_category, []::VARCHAR[]) AS display_category,
            coalesce(display_tag, []::VARCHAR[]) AS display_tag
        FROM aggregated
        """
    )


def collect_summary(connection: duckdb.DuckDBPyConnection) -> dict[str, object]:
    summary: dict[str, object] = {}
    summary["master"] = {
        "post_rows": scalar(connection, "SELECT count(*) FROM master_posts"),
        "image_rows": scalar(connection, "SELECT count(*) FROM master_images"),
        "unique_image_identities": scalar(
            connection,
            "SELECT count(DISTINCT (post_id, image_index)) FROM master_images",
        ),
        "label_rows_category_tag": scalar(
            connection, "SELECT count(*) FROM master_labels"
        ),
    }
    split_rows = fetch_dicts(
        connection,
        """
        SELECT
            sp.split,
            count(*) AS input_posts,
            count(*) FILTER (
                WHERE mp.post_id IS NULL
            ) AS input_posts_missing_master,
            count(*) FILTER (
                WHERE try_cast(sp.post_id AS BIGINT) IS NULL
                   OR try_cast(sp.post_id AS BIGINT) <= 0
            ) AS invalid_input_post_ids,
            (
                SELECT count(*) FROM raw_split_posts rp
                WHERE rp.split = sp.split
            ) - count(*) AS duplicate_input_post_rows
        FROM split_posts sp
        LEFT JOIN master_posts mp USING (post_id)
        GROUP BY sp.split
        ORDER BY sp.split
        """,
    )
    summary["split_boundaries"] = split_rows

    summary["split_overlap"] = fetch_dicts(
        connection,
        """
        SELECT post_id, count(DISTINCT split) AS split_count,
               list_sort(list(DISTINCT split)) AS splits
        FROM split_posts
        GROUP BY post_id
        HAVING count(DISTINCT split) > 1
        ORDER BY post_id
        """,
    )
    summary["per_split"] = fetch_dicts(
        connection,
        f"""
        WITH master_counts AS (
            SELECT
                split,
                count(*) AS master_images,
                count(DISTINCT post_id) AS master_image_posts,
                count(*) FILTER (WHERE has_http_200_r2_url) AS source_http_200,
                count(*) FILTER (WHERE NOT has_http_200_r2_url) AS source_missing,
                count(*) FILTER (
                    WHERE inventory_image_name IS NULL
                       OR trim(inventory_image_name) = ''
                ) AS inventory_name_missing,
                count(*) FILTER (
                    WHERE (inventory_image_name IS NULL
                           OR trim(inventory_image_name) = '')
                      AND actual_r2_image_name IS NOT NULL
                      AND trim(actual_r2_image_name) <> ''
                ) AS actual_name_fallback,
                count(*) FILTER (
                    WHERE (inventory_image_name IS NULL
                           OR trim(inventory_image_name) = '')
                      AND (actual_r2_image_name IS NULL
                           OR trim(actual_r2_image_name) = '')
                ) AS synthetic_name_fallback
            FROM selected_master_images
            GROUP BY split
        ), delivery_counts AS (
            SELECT
                split,
                count(*) AS delivery_images,
                count(DISTINCT (post_id, image_index)) AS delivery_identities,
                count(DISTINCT post_id) AS delivery_posts,
                count(DISTINCT url) AS delivery_urls,
                count(*) FILTER (
                    WHERE post_id IS NULL OR trim(post_id) = ''
                       OR image_name IS NULL OR trim(image_name) = ''
                       OR image_index IS NULL OR url IS NULL OR trim(url) = ''
                       OR category IS NULL OR post_tag IS NULL
                ) AS null_or_blank_core,
                count(*) FILTER (
                    WHERE url <> {sql_string(PUBLIC_BASE)} || 'cut/' || post_id
                          || '/' || image_index::VARCHAR || '.webp'
                ) AS invalid_url_formula
            FROM deliveries
            GROUP BY split
        ), evidence_counts AS (
            SELECT
                split,
                count(*) AS evidence_images,
                count(*) FILTER (WHERE in_active) AS active_images,
                count(*) FILTER (WHERE in_state) AS state_images,
                count(*) FILTER (WHERE in_active AND in_state) AS evidence_overlap,
                count(*) FILTER (
                    WHERE key_version_count <> 1
                       OR cut_key <> 'cut/' || post_id || '/'
                                      || image_index::VARCHAR || '.webp'
                ) AS invalid_evidence_keys
            FROM completion_evidence
            GROUP BY split
        ), differences AS (
            SELECT
                s.split,
                count(*) FILTER (WHERE issue = 'delivery_not_master')
                    AS delivery_not_master,
                count(*) FILTER (WHERE issue = 'master_not_delivery')
                    AS master_not_delivery,
                count(*) FILTER (WHERE issue = 'image_name_mismatch')
                    AS image_name_mismatch,
                count(*) FILTER (WHERE issue = 'delivery_without_evidence')
                    AS delivery_without_evidence,
                count(*) FILTER (WHERE issue = 'evidence_without_delivery')
                    AS evidence_without_delivery,
                count(*) FILTER (WHERE issue = 'category_mismatch')
                    AS category_mismatch,
                count(*) FILTER (WHERE issue = 'post_tag_mismatch')
                    AS post_tag_mismatch
            FROM (
                SELECT split, 'delivery_not_master' issue
                FROM deliveries d ANTI JOIN selected_master_images m
                USING (split, post_id, image_index)
                UNION ALL
                SELECT split, 'master_not_delivery'
                FROM selected_master_images m ANTI JOIN deliveries d
                USING (split, post_id, image_index)
                UNION ALL
                SELECT d.split, 'image_name_mismatch'
                FROM deliveries d JOIN selected_master_images m
                USING (split, post_id, image_index)
                WHERE d.image_name IS DISTINCT FROM m.expected_image_name
                UNION ALL
                SELECT split, 'delivery_without_evidence'
                FROM deliveries d ANTI JOIN completion_evidence e
                USING (split, post_id, image_index)
                UNION ALL
                SELECT split, 'evidence_without_delivery'
                FROM completion_evidence e ANTI JOIN deliveries d
                USING (split, post_id, image_index)
                UNION ALL
                SELECT d.split, 'category_mismatch'
                FROM deliveries d JOIN selected_label_lists l
                USING (split, post_id)
                WHERE d.category IS DISTINCT FROM l.category
                UNION ALL
                SELECT d.split, 'post_tag_mismatch'
                FROM deliveries d JOIN selected_label_lists l
                USING (split, post_id)
                WHERE d.post_tag IS DISTINCT FROM l.post_tag
            ) s
            GROUP BY s.split
        ), exclusions AS (
            SELECT
                m.split,
                count(*) AS excluded_images,
                count(*) FILTER (WHERE m.has_http_200_r2_url)
                    AS excluded_source_http_200,
                count(*) FILTER (WHERE NOT m.has_http_200_r2_url)
                    AS excluded_source_missing,
                count(DISTINCT m.post_id) AS excluded_posts
            FROM selected_master_images m
            ANTI JOIN deliveries d USING (split, post_id, image_index)
            GROUP BY m.split
        ), labels AS (
            SELECT
                l.split,
                count(*) AS delivery_label_posts,
                count(*) FILTER (WHERE len(l.category) = 0)
                    AS empty_category_posts,
                count(*) FILTER (WHERE len(l.post_tag) = 0)
                    AS empty_tag_posts,
                count(*) FILTER (
                    WHERE l.category IS DISTINCT FROM l.display_category
                       OR l.post_tag IS DISTINCT FROM l.display_tag
                ) AS normalized_differs_from_display_posts
            FROM selected_label_lists l
            GROUP BY l.split
        )
        SELECT *
        FROM master_counts
        JOIN delivery_counts USING (split)
        JOIN evidence_counts USING (split)
        JOIN differences USING (split)
        JOIN exclusions USING (split)
        JOIN labels USING (split)
        ORDER BY split
        """,
    )
    summary["cross_delivery_overlap"] = fetch_dicts(
        connection,
        """
        SELECT
            a.split AS split_a,
            b.split AS split_b,
            count(*) AS overlapping_identities
        FROM deliveries a
        JOIN deliveries b USING (post_id, image_index)
        WHERE a.split < b.split
        GROUP BY a.split, b.split
        ORDER BY a.split, b.split
        """,
    )
    summary["input_post_image_count_issues"] = fetch_dicts(
        connection,
        """
        WITH actual AS (
            SELECT split, post_id, count(*) AS actual_count
            FROM selected_master_images GROUP BY split, post_id
        )
        SELECT
            a.split,
            count(*) FILTER (
                WHERE p.canonical_image_count <> a.actual_count
            ) AS canonical_count_mismatch_posts,
            count(*) FILTER (
                WHERE p.declared_image_count IS NOT NULL
                  AND p.declared_image_count <> a.actual_count
            ) AS declared_count_mismatch_posts,
            count(*) FILTER (
                WHERE x.min_index <> 0 OR x.max_index <> x.image_count - 1
            ) AS non_contiguous_index_posts
        FROM actual a
        JOIN master_posts p USING (post_id)
        JOIN (
            SELECT split, post_id, min(image_index) AS min_index,
                   max(image_index) AS max_index, count(*) AS image_count
            FROM selected_master_images GROUP BY split, post_id
        ) x USING (split, post_id)
        GROUP BY a.split
        ORDER BY a.split
        """,
    )
    summary["state_outside_split"] = fetch_dicts(
        connection,
        """
        SELECT u.split, count(*) AS rows_outside_split
        FROM uploaded_states u
        ANTI JOIN split_posts p USING (split, post_id)
        GROUP BY u.split ORDER BY u.split
        """,
    )
    summary["delivery_file_fingerprints"] = []
    for split in SPLITS:
        path = DELIVERY_ROOT / f"{split.name}_20260720" / split.main_file
        summary["delivery_file_fingerprints"].append(
            {
                "split": split.name,
                "path": str(path),
                "rows": pq.ParquetFile(path).metadata.num_rows,
                "bytes": path.stat().st_size,
                "sha256": sha256_file(path),
            }
        )
    return summary


def write_audit_tables(
    connection: duckdb.DuckDBPyConnection, output_dir: Path
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    exports = {
        "identity_or_name_mismatches.csv": """
            SELECT
                coalesce(d.split, m.split) AS split,
                coalesce(d.post_id, m.post_id) AS post_id,
                coalesce(d.image_index, m.image_index) AS image_index,
                d.image_name AS delivery_image_name,
                m.expected_image_name,
                CASE
                    WHEN d.post_id IS NULL THEN 'master_not_delivery'
                    WHEN m.post_id IS NULL THEN 'delivery_not_master'
                    WHEN d.image_name IS DISTINCT FROM m.expected_image_name
                        THEN 'image_name_mismatch'
                END AS issue
            FROM deliveries d
            FULL OUTER JOIN selected_master_images m
            USING (split, post_id, image_index)
            WHERE d.post_id IS NULL OR m.post_id IS NULL
               OR d.image_name IS DISTINCT FROM m.expected_image_name
            ORDER BY split, try_cast(post_id AS BIGINT), image_index
        """,
        "completion_mismatches.csv": """
            SELECT
                coalesce(d.split, e.split) AS split,
                coalesce(d.post_id, e.post_id) AS post_id,
                coalesce(d.image_index, e.image_index) AS image_index,
                e.cut_key,
                CASE
                    WHEN d.post_id IS NULL THEN 'evidence_without_delivery'
                    WHEN e.post_id IS NULL THEN 'delivery_without_evidence'
                END AS issue
            FROM deliveries d
            FULL OUTER JOIN completion_evidence e
            USING (split, post_id, image_index)
            WHERE d.post_id IS NULL OR e.post_id IS NULL
            ORDER BY split, try_cast(post_id AS BIGINT), image_index
        """,
        "label_mismatches.csv": """
            SELECT DISTINCT
                d.split,
                d.post_id,
                d.category AS delivery_category,
                l.category AS expected_category,
                d.post_tag AS delivery_post_tag,
                l.post_tag AS expected_post_tag
            FROM deliveries d
            JOIN selected_label_lists l USING (split, post_id)
            WHERE d.category IS DISTINCT FROM l.category
               OR d.post_tag IS DISTINCT FROM l.post_tag
            ORDER BY split, try_cast(post_id AS BIGINT)
        """,
        "excluded_images.csv": """
            SELECT
                m.split,
                m.post_id,
                m.image_index,
                m.expected_image_name,
                m.has_http_200_r2_url,
                m.actual_r2_url_status,
                e.cut_key AS completion_cut_key
            FROM selected_master_images m
            ANTI JOIN deliveries d USING (split, post_id, image_index)
            LEFT JOIN completion_evidence e
            USING (split, post_id, image_index)
            ORDER BY split, try_cast(post_id AS BIGINT), image_index
        """,
        "image_name_fallbacks.csv": """
            SELECT split, post_id, image_index, inventory_image_name,
                   actual_r2_image_name, expected_image_name,
                   CASE
                       WHEN actual_r2_image_name IS NOT NULL
                        AND trim(actual_r2_image_name) <> ''
                           THEN 'actual_r2_image_name'
                       ELSE 'synthetic_index_webp'
                   END AS fallback_source
            FROM selected_master_images
            WHERE inventory_image_name IS NULL
               OR trim(inventory_image_name) = ''
            ORDER BY split, try_cast(post_id AS BIGINT), image_index
        """,
        "normalized_vs_display_label_examples.csv": """
            SELECT split, post_id, display_category, category,
                   display_tag, post_tag
            FROM selected_label_lists
            WHERE category IS DISTINCT FROM display_category
               OR post_tag IS DISTINCT FROM display_tag
            ORDER BY split, try_cast(post_id AS BIGINT)
            LIMIT 1000
        """,
        "split_post_overlap.csv": """
            SELECT post_id, count(DISTINCT split) AS split_count,
                   list_sort(list(DISTINCT split)) AS splits
            FROM split_posts
            GROUP BY post_id
            HAVING count(DISTINCT split) > 1
            ORDER BY try_cast(post_id AS BIGINT)
        """,
    }
    for name, query in exports.items():
        connection.execute(
            f"COPY ({query}) TO {sql_string(output_dir / name)} "
            "(FORMAT CSV, HEADER TRUE)"
        )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--inventory", type=Path, default=INVENTORY)
    parser.add_argument("--delivery-root", type=Path, default=DELIVERY_ROOT)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT)
    args = parser.parse_args()
    if args.output_dir.exists():
        raise FileExistsError(args.output_dir)
    args.output_dir.mkdir(parents=True)
    temp_dir = args.output_dir / "duckdb_temp"
    temp_dir.mkdir()
    database_path = args.output_dir / "audit.duckdb"
    connection = duckdb.connect(str(database_path))
    connection.execute("SET threads=8")
    connection.execute("SET memory_limit='16GB'")
    connection.execute(f"SET temp_directory={sql_string(temp_dir)}")
    connection.execute("SET preserve_insertion_order=false")
    setup_relations(connection, args.inventory, args.delivery_root)
    materialize_audit_relations(connection)
    summary = collect_summary(connection)
    write_audit_tables(connection, args.output_dir)
    summary["generated_at_utc"] = datetime.now(UTC).isoformat()
    summary["authoritative_inventory"] = str(args.inventory)
    summary["public_base_url"] = PUBLIC_BASE
    (args.output_dir / "audit_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, default=str) + "\n",
        encoding="utf-8",
    )
    connection.close()
    print(args.output_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
