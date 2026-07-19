#!/usr/bin/env python3
"""从最终 PornPics inventory 生成 post 裁切逐图 R2 路由清单。"""

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Optional

import duckdb


REQUIRED_SOURCE_COLUMNS = {
    "post_id",
    "image_index",
    "image_name",
    "actual_r2_url",
    "actual_r2_location",
    "actual_r2_url_status",
    "actual_r2_is_valid_r2_url",
    "actual_r2_http_status",
}


def _sql_path(path: Path) -> str:
    """转义 DuckDB SQL 字符串中的路径。"""
    return str(path.resolve()).replace("'", "''")


def _utc_now() -> str:
    """返回 UTC ISO 时间。"""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def prepare_routes(
    source_path: Path,
    output_path: Path,
    manifest_path: Path,
    temp_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """生成按 post/image_index 排序的最小逐图路由 Parquet。

    Args:
        source_path: `image_actual_r2_url.parquet` 权威输入
        output_path: 排序后的路由 Parquet
        manifest_path: 对账 JSON
        temp_dir: DuckDB 外部排序临时目录

    Returns:
        路由清单统计
    """
    source_path = source_path.resolve()
    output_path = output_path.resolve()
    manifest_path = manifest_path.resolve()
    if not source_path.is_file():
        raise FileNotFoundError(f"权威 R2 清单不存在: {source_path}")
    for target in (output_path, manifest_path):
        if target.exists():
            raise FileExistsError(f"输出已存在，为避免覆盖请先确认: {target}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    output_partial = output_path.with_suffix(output_path.suffix + ".partial")
    manifest_partial = manifest_path.with_suffix(manifest_path.suffix + ".partial")
    for partial in (output_partial, manifest_partial):
        if partial.exists():
            raise FileExistsError(f"发现未确认的临时输出: {partial}")

    effective_temp_dir = (
        temp_dir.resolve()
        if temp_dir is not None
        else output_path.parent / ".prepare_post_crop_routes_tmp"
    )
    effective_temp_dir.mkdir(parents=True, exist_ok=True)

    connection = duckdb.connect()
    try:
        connection.execute("SET threads=8")
        connection.execute(f"SET temp_directory='{_sql_path(effective_temp_dir)}'")
        source_sql = _sql_path(source_path)
        columns = {
            str(row[0])
            for row in connection.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{source_sql}')"
            ).fetchall()
        }
        missing_columns = sorted(REQUIRED_SOURCE_COLUMNS - columns)
        if missing_columns:
            raise ValueError(
                "权威 R2 清单缺少列: " + ", ".join(missing_columns)
            )

        stats_row = connection.execute(
            f"""
            WITH source AS (
                SELECT
                    post_id,
                    image_index,
                    actual_r2_url,
                    actual_r2_url_status,
                    actual_r2_is_valid_r2_url,
                    actual_r2_http_status
                FROM read_parquet('{source_sql}')
            ),
            post_status AS (
                SELECT
                    post_id,
                    count(*) FILTER (WHERE actual_r2_url IS NULL) AS missing_count
                FROM source
                GROUP BY post_id
            )
            SELECT
                count(*) AS image_rows,
                count(DISTINCT post_id) AS post_rows,
                count(*) FILTER (WHERE actual_r2_url IS NOT NULL)
                    AS available_image_rows,
                count(*) FILTER (WHERE actual_r2_url IS NULL) AS missing_image_rows,
                (SELECT count(*) FROM post_status WHERE missing_count = 0)
                    AS complete_post_rows,
                (SELECT count(*) FROM post_status WHERE missing_count > 0)
                    AS incomplete_post_rows,
                count(*) - count(DISTINCT (post_id, image_index))
                    AS duplicate_image_rows,
                count(*) FILTER (
                    WHERE post_id IS NULL
                        OR image_index IS NULL
                        OR image_index < 0
                ) AS invalid_identity_rows,
                count(*) FILTER (
                    WHERE actual_r2_url IS NOT NULL
                        AND (
                            actual_r2_url NOT LIKE 'https://%'
                            OR actual_r2_url_status <> 'http_200'
                            OR actual_r2_is_valid_r2_url IS NOT TRUE
                            OR actual_r2_http_status <> 200
                        )
                ) AS invalid_selected_url_rows,
                count(*) FILTER (
                    WHERE actual_r2_url IS NULL
                        AND (
                            actual_r2_is_valid_r2_url IS TRUE
                            OR actual_r2_url_status = 'http_200'
                            OR actual_r2_http_status = 200
                        )
                ) AS inconsistent_missing_url_rows
            FROM source
            """
        ).fetchone()
        assert stats_row is not None
        (
            image_rows,
            post_rows,
            available_image_rows,
            missing_image_rows,
            complete_post_rows,
            incomplete_post_rows,
            duplicate_image_rows,
            invalid_identity_rows,
            invalid_selected_url_rows,
            inconsistent_missing_url_rows,
        ) = [int(value) for value in stats_row]
        if duplicate_image_rows:
            raise ValueError(
                f"权威 R2 清单存在重复 (post_id,image_index): {duplicate_image_rows}"
            )
        if invalid_identity_rows:
            raise ValueError(f"权威 R2 清单存在非法图片身份: {invalid_identity_rows}")
        if invalid_selected_url_rows:
            raise ValueError(
                "权威 R2 清单存在非 HTTP 200 的已选 URL: "
                f"{invalid_selected_url_rows}"
            )
        if inconsistent_missing_url_rows:
            raise ValueError(
                "权威 R2 清单的缺失 URL 状态不一致: "
                f"{inconsistent_missing_url_rows}"
            )

        output_sql = _sql_path(output_partial)
        connection.execute(
            f"""
            COPY (
                SELECT
                    post_id::VARCHAR AS post_id,
                    image_index::INTEGER AS image_index,
                    coalesce(
                        nullif(trim(image_name), ''),
                        image_index::VARCHAR || '.webp'
                    ) AS image_name,
                    actual_r2_url AS source_url,
                    actual_r2_location AS source_location,
                    actual_r2_url_status AS source_status,
                    actual_r2_is_valid_r2_url AS source_is_valid,
                    actual_r2_http_status::INTEGER AS source_http_status
                FROM read_parquet('{source_sql}')
                ORDER BY post_id::BIGINT, image_index
            ) TO '{output_sql}' (
                FORMAT PARQUET,
                COMPRESSION ZSTD,
                ROW_GROUP_SIZE 100000
            )
            """
        )

        counts = {
            "image_rows": image_rows,
            "post_rows": post_rows,
            "available_image_rows": available_image_rows,
            "missing_image_rows": missing_image_rows,
            "complete_post_rows": complete_post_rows,
            "incomplete_post_rows": incomplete_post_rows,
        }
        source_stat = source_path.stat()
        summary: Dict[str, Any] = {
            "schema_version": 1,
            "generated_at_utc": _utc_now(),
            "source": {
                "path": str(source_path),
                "size": source_stat.st_size,
                "mtime_ns": source_stat.st_mtime_ns,
            },
            "output": {
                "path": str(output_path),
                "sort_order": ["post_id_numeric", "image_index"],
                "key_schema": "cut/{post_id}/{image_index}.webp",
            },
            "counts": counts,
        }
        manifest_partial.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        os.replace(output_partial, output_path)
        os.replace(manifest_partial, manifest_path)
        return summary
    finally:
        connection.close()


def build_argument_parser() -> argparse.ArgumentParser:
    """构建命令行解析器。"""
    parser = argparse.ArgumentParser(
        description="从最终 image_actual_r2_url.parquet 生成裁切逐图路由清单"
    )
    parser.add_argument("--source", type=Path, required=True, help="权威 R2 URL Parquet")
    parser.add_argument("--output", type=Path, required=True, help="输出路由 Parquet")
    parser.add_argument(
        "--manifest", type=Path, required=True, help="输出对账 manifest JSON"
    )
    parser.add_argument("--temp-dir", type=Path, help="DuckDB 外部排序临时目录")
    return parser


def main() -> None:
    """命令行入口。"""
    args = build_argument_parser().parse_args()
    summary = prepare_routes(
        source_path=args.source,
        output_path=args.output,
        manifest_path=args.manifest,
        temp_dir=args.temp_dir,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
