#!/usr/bin/env python3
"""按剩余图片工作量为多台裁切节点生成互斥 post 输入分片。"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import re
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq


NODE_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*")


@dataclass(frozen=True)
class NodeSpec:
    """参与分片的节点及其相对图片处理能力。"""

    name: str
    weight: float


def parse_node_specs(values: Sequence[str]) -> list[NodeSpec]:
    """解析可重复的 ``name=weight`` 节点参数。"""
    if not values:
        raise ValueError("至少需要一个 --node name=weight")
    result: list[NodeSpec] = []
    seen: set[str] = set()
    for value in values:
        if "=" not in value:
            raise ValueError(f"节点参数必须为 name=weight: {value!r}")
        name, raw_weight = value.split("=", 1)
        name = name.strip()
        if NODE_NAME_RE.fullmatch(name) is None:
            raise ValueError(f"节点名不安全: {name!r}")
        if name in seen:
            raise ValueError(f"节点名重复: {name}")
        try:
            weight = float(raw_weight)
        except ValueError as exc:
            raise ValueError(f"节点权重不是数值: {value!r}") from exc
        if not math.isfinite(weight) or weight <= 0:
            raise ValueError(f"节点权重必须为正有限数: {value!r}")
        seen.add(name)
        result.append(NodeSpec(name, weight))
    return result


def sha256_file(path: Path) -> str:
    """流式计算文件 SHA-256。"""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def parse_detection_post_id(custom_id: str) -> str:
    """从检测 CSV 的 ``post_id_image_index`` 提取 post id。"""
    if "_" not in custom_id:
        raise ValueError(f"custom_id 缺少图片索引: {custom_id!r}")
    post_id, raw_index = custom_id.rsplit("_", 1)
    if not post_id:
        raise ValueError(f"custom_id 缺少 post id: {custom_id!r}")
    try:
        image_index = int(raw_index)
    except ValueError as exc:
        raise ValueError(f"custom_id 图片索引无效: {custom_id!r}") from exc
    if image_index < 0:
        raise ValueError(f"custom_id 图片索引不能为负数: {custom_id!r}")
    return post_id


def load_post_ids(path: Path) -> list[str]:
    """按输入顺序读取唯一 post id。"""
    result: list[str] = []
    seen: set[str] = set()
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            post_id = line.strip()
            if not post_id:
                continue
            if post_id in seen:
                raise ValueError(f"post_ids 存在重复: line={line_number} id={post_id}")
            seen.add(post_id)
            result.append(post_id)
    if not result:
        raise ValueError("post_ids 为空")
    return result


def _require_parquet_columns(path: Path, columns: Sequence[str]) -> None:
    parquet = pq.ParquetFile(path)
    missing = [column for column in columns if column not in parquet.schema.names]
    if missing:
        raise ValueError(f"{path} 缺少列: {', '.join(missing)}")


def _duckdb_path(path: Path) -> str:
    return str(path.resolve()).replace("'", "''")


def load_post_workloads(
    post_ids: Sequence[str],
    image_routes_parquet: Path,
    completed_manifest_parquet: Path,
) -> tuple[dict[str, int], dict[str, dict[str, int | bool]]]:
    """计算每个 post 的路由、保护和剩余图片数。"""
    route_columns = (
        "post_id",
        "image_index",
        "source_is_valid",
        "source_http_status",
    )
    completed_columns = ("post_id", "image_index", "new_r2_key")
    _require_parquet_columns(image_routes_parquet, route_columns)
    _require_parquet_columns(completed_manifest_parquet, completed_columns)

    connection = duckdb.connect()
    candidates = pa.table({"post_id": list(post_ids)})
    connection.register("candidate_posts_arrow", candidates)
    connection.execute(
        """
        CREATE TEMP TABLE candidate_posts AS
        SELECT post_id, row_number() OVER () AS input_order
        FROM candidate_posts_arrow
        """
    )
    connection.execute(
        f"""
        CREATE TEMP TABLE candidate_routes AS
        SELECT
          CAST(r.post_id AS VARCHAR) AS post_id,
          CAST(r.image_index AS BIGINT) AS image_index,
          CAST(r.source_is_valid AS BOOLEAN) AS source_is_valid,
          TRY_CAST(r.source_http_status AS BIGINT) AS source_http_status
        FROM read_parquet('{_duckdb_path(image_routes_parquet)}') AS r
        INNER JOIN candidate_posts AS p
          ON CAST(r.post_id AS VARCHAR) = p.post_id
        """
    )
    invalid_routes = connection.execute(
        """
        SELECT post_id, image_index
        FROM candidate_routes
        WHERE image_index IS NULL OR image_index < 0
        LIMIT 20
        """
    ).fetchall()
    if invalid_routes:
        raise ValueError(f"逐图路由存在无效 image_index: {invalid_routes!r}")
    duplicate_routes = connection.execute(
        """
        SELECT post_id, image_index, COUNT(*) AS copies
        FROM candidate_routes
        GROUP BY post_id, image_index
        HAVING copies != 1
        LIMIT 20
        """
    ).fetchall()
    if duplicate_routes:
        raise ValueError(f"逐图路由存在重复 identity: {duplicate_routes!r}")
    missing_routes = [
        row[0]
        for row in connection.execute(
            """
            SELECT p.post_id
            FROM candidate_posts AS p
            LEFT JOIN candidate_routes AS r USING (post_id)
            GROUP BY p.post_id, p.input_order
            HAVING COUNT(r.image_index) = 0
            ORDER BY p.input_order
            LIMIT 20
            """
        ).fetchall()
    ]
    if missing_routes:
        raise ValueError(
            f"逐图路由未覆盖 post，示例={missing_routes}"
        )

    connection.execute(
        f"""
        CREATE TEMP TABLE candidate_completed AS
        SELECT
          CAST(c.post_id AS VARCHAR) AS post_id,
          CAST(c.image_index AS BIGINT) AS image_index,
          CAST(c.new_r2_key AS VARCHAR) AS new_r2_key
        FROM read_parquet('{_duckdb_path(completed_manifest_parquet)}') AS c
        INNER JOIN candidate_posts AS p
          ON CAST(c.post_id AS VARCHAR) = p.post_id
        """
    )
    invalid_completed = connection.execute(
        """
        SELECT post_id, image_index, new_r2_key
        FROM candidate_completed
        WHERE image_index IS NULL
           OR image_index < 0
           OR new_r2_key IS NULL
           OR new_r2_key !=
              'cut/' || post_id || '/' || CAST(image_index AS VARCHAR) || '.webp'
        LIMIT 20
        """
    ).fetchall()
    if invalid_completed:
        raise ValueError(
            f"完成清单 key 不符合固定格式: {invalid_completed!r}"
        )
    duplicate_completed = connection.execute(
        """
        SELECT post_id, image_index, COUNT(*) AS copies
        FROM candidate_completed
        GROUP BY post_id, image_index
        HAVING copies != 1
        LIMIT 20
        """
    ).fetchall()
    if duplicate_completed:
        raise ValueError(f"完成清单存在重复 identity: {duplicate_completed!r}")

    workloads: dict[str, int] = {}
    details: dict[str, dict[str, int | bool]] = {}
    rows = connection.execute(
        """
        WITH route_stats AS (
          SELECT
            post_id,
            COUNT(*) AS route_images,
            BOOL_OR(
              source_is_valid IS DISTINCT FROM TRUE
              OR COALESCE(source_http_status, 0) != 200
            ) AS incomplete
          FROM candidate_routes
          GROUP BY post_id
        ),
        protected_stats AS (
          SELECT r.post_id, COUNT(*) AS protected_images
          FROM candidate_routes AS r
          INNER JOIN candidate_completed AS c
            USING (post_id, image_index)
          GROUP BY r.post_id
        )
        SELECT
          p.post_id,
          rs.route_images,
          COALESCE(ps.protected_images, 0) AS protected_images,
          rs.incomplete
        FROM candidate_posts AS p
        INNER JOIN route_stats AS rs USING (post_id)
        LEFT JOIN protected_stats AS ps USING (post_id)
        ORDER BY p.input_order
        """
    ).fetchall()
    connection.close()

    for post_id, route_count, protected_count, incomplete in rows:
        remaining = int(route_count) - int(protected_count)
        blocked = remaining if bool(incomplete) else 0
        processable = remaining - blocked
        workloads[post_id] = processable
        details[post_id] = {
            "route_images": int(route_count),
            "protected_images": int(protected_count),
            "incomplete": bool(incomplete),
            "remaining_images": remaining,
            "blocked_images": blocked,
            "processable_images": processable,
        }
    return workloads, details


def assign_posts_weighted(
    workloads: dict[str, int], nodes: Sequence[NodeSpec]
) -> dict[str, str]:
    """以 normalized load 最小为准做确定性 greedy 分配。"""
    if not nodes:
        raise ValueError("节点列表为空")
    loads = [0 for _ in nodes]
    post_loads = [0 for _ in nodes]
    assignments: dict[str, str] = {}
    ordered_posts = sorted(workloads, key=lambda post_id: (-workloads[post_id], post_id))
    for post_id in ordered_posts:
        work = int(workloads[post_id])
        if work < 0:
            raise ValueError(f"post 工作量不能为负数: {post_id}={work}")
        if work == 0:
            selected = min(
                range(len(nodes)),
                key=lambda index: (
                    post_loads[index] / nodes[index].weight,
                    index,
                ),
            )
        else:
            selected = min(
                range(len(nodes)),
                key=lambda index: (
                    loads[index] / nodes[index].weight,
                    post_loads[index] / nodes[index].weight,
                    index,
                ),
            )
        assignments[post_id] = nodes[selected].name
        loads[selected] += work
        post_loads[selected] += 1
    return assignments


def _file_identity(path: Path, *, reported_path: Path | None = None) -> dict[str, Any]:
    return {
        "path": str((reported_path or path).resolve()),
        "bytes": path.stat().st_size,
        "sha256": sha256_file(path),
    }


def prepare_weighted_shards(
    *,
    detection_csv: Path,
    post_ids_path: Path,
    image_routes_parquet: Path,
    completed_manifest_parquet: Path,
    output_dir: Path,
    nodes: Sequence[NodeSpec],
) -> dict[str, Any]:
    """生成互斥 CSV/post_ids 分片和可审计 manifest。"""
    if output_dir.exists():
        raise ValueError(f"输出目录已存在，拒绝覆盖: {output_dir}")

    post_ids = load_post_ids(post_ids_path)
    workloads, details = load_post_workloads(
        post_ids, image_routes_parquet, completed_manifest_parquet
    )
    assignments = assign_posts_weighted(workloads, nodes)

    output_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = output_dir.parent / f".{output_dir.name}.tmp-{uuid.uuid4().hex}"
    staging_dir.mkdir()
    published = False
    node_dirs: dict[str, Path] = {}
    post_handles: dict[str, Any] = {}
    detection_handles: dict[str, Any] = {}
    detection_writers: dict[str, csv.writer] = {}
    node_post_counts = {node.name: 0 for node in nodes}
    node_detection_counts = {node.name: 0 for node in nodes}
    detection_posts: set[str] = set()

    try:
        try:
            for node in nodes:
                node_dir = staging_dir / node.name
                node_dir.mkdir()
                node_dirs[node.name] = node_dir
                post_handles[node.name] = (node_dir / "post_ids.txt").open(
                    "w", encoding="utf-8", newline="\n"
                )

            for post_id in post_ids:
                node_name = assignments[post_id]
                post_handles[node_name].write(post_id + "\n")
                node_post_counts[node_name] += 1

            with detection_csv.open("r", encoding="utf-8", newline="") as source:
                reader = csv.reader(source)
                try:
                    header = next(reader)
                except StopIteration as exc:
                    raise ValueError("检测 CSV 为空") from exc
                if "custom_id" not in header:
                    raise ValueError("检测 CSV 缺少 custom_id 列")
                custom_id_index = header.index("custom_id")

                for node in nodes:
                    handle = (
                        node_dirs[node.name] / "watermark_detection.csv"
                    ).open("w", encoding="utf-8", newline="")
                    detection_handles[node.name] = handle
                    writer = csv.writer(handle, lineterminator="\n")
                    detection_writers[node.name] = writer
                    writer.writerow(header)

                for line_number, row in enumerate(reader, 2):
                    if custom_id_index >= len(row):
                        raise ValueError(
                            f"检测 CSV 行列数不足: line={line_number}"
                        )
                    post_id = parse_detection_post_id(row[custom_id_index].strip())
                    node_name = assignments.get(post_id)
                    if node_name is None:
                        raise ValueError(
                            "检测 CSV post 不在 post_ids: "
                            f"line={line_number} id={post_id}"
                        )
                    detection_writers[node_name].writerow(row)
                    detection_posts.add(post_id)
                    node_detection_counts[node_name] += 1
        finally:
            for handle in post_handles.values():
                handle.close()
            for handle in detection_handles.values():
                handle.close()

        missing_detections = set(post_ids) - detection_posts
        if missing_detections:
            examples = sorted(missing_detections)[:20]
            raise ValueError(
                f"post_ids 中有 {len(missing_detections)} 个 post 无检测行，"
                f"示例={examples}"
            )

        node_rows: list[dict[str, Any]] = []
        for node in nodes:
            assigned = [
                post_id for post_id in post_ids if assignments[post_id] == node.name
            ]
            route_images = sum(
                int(details[post_id]["route_images"]) for post_id in assigned
            )
            protected_images = sum(
                int(details[post_id]["protected_images"]) for post_id in assigned
            )
            incomplete_count = sum(
                bool(details[post_id]["incomplete"]) for post_id in assigned
            )
            remaining_images = sum(
                int(details[post_id]["remaining_images"]) for post_id in assigned
            )
            blocked_images = sum(
                int(details[post_id]["blocked_images"]) for post_id in assigned
            )
            processable_images = sum(
                int(details[post_id]["processable_images"]) for post_id in assigned
            )
            node_dir = node_dirs[node.name]
            final_node_dir = output_dir / node.name
            node_rows.append(
                {
                    "name": node.name,
                    "weight": node.weight,
                    "posts": node_post_counts[node.name],
                    "detection_rows": node_detection_counts[node.name],
                    "route_images": route_images,
                    "protected_images": protected_images,
                    "incomplete_posts": incomplete_count,
                    "remaining_images": remaining_images,
                    "blocked_images": blocked_images,
                    "processable_images": processable_images,
                    "estimated_seconds": processable_images / node.weight,
                    "outputs": {
                        "detection_csv": _file_identity(
                            node_dir / "watermark_detection.csv",
                            reported_path=final_node_dir / "watermark_detection.csv",
                        ),
                        "post_ids": _file_identity(
                            node_dir / "post_ids.txt",
                            reported_path=final_node_dir / "post_ids.txt",
                        ),
                    },
                }
            )

        manifest: dict[str, Any] = {
            "schema_version": 1,
            "algorithm": "deterministic_weighted_greedy_v1",
            "inputs": {
                "detection_csv": _file_identity(detection_csv),
                "post_ids": _file_identity(post_ids_path),
                "image_routes_parquet": _file_identity(image_routes_parquet),
                "completed_manifest_parquet": _file_identity(
                    completed_manifest_parquet
                ),
            },
            "totals": {
                "posts": len(post_ids),
                "detection_rows": sum(node_detection_counts.values()),
                "route_images": sum(
                    int(details[post_id]["route_images"]) for post_id in post_ids
                ),
                "protected_images": sum(
                    int(details[post_id]["protected_images"]) for post_id in post_ids
                ),
                "incomplete_posts": sum(
                    bool(details[post_id]["incomplete"]) for post_id in post_ids
                ),
                "remaining_images": sum(
                    int(details[post_id]["remaining_images"]) for post_id in post_ids
                ),
                "blocked_images": sum(
                    int(details[post_id]["blocked_images"]) for post_id in post_ids
                ),
                "processable_images": sum(workloads.values()),
            },
            "nodes": node_rows,
        }
        manifest_path = staging_dir / "manifest.json"
        manifest_path.write_text(
            json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        for node_dir in node_dirs.values():
            for file_name in ("watermark_detection.csv", "post_ids.txt"):
                with (node_dir / file_name).open("r+b") as handle:
                    os.fsync(handle.fileno())
        with manifest_path.open("r+b") as handle:
            os.fsync(handle.fileno())
        os.replace(staging_dir, output_dir)
        published = True
        return manifest
    finally:
        if not published:
            shutil.rmtree(staging_dir, ignore_errors=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--detection-csv", type=Path, required=True)
    parser.add_argument("--post-ids", type=Path, required=True)
    parser.add_argument("--image-routes-parquet", type=Path, required=True)
    parser.add_argument("--completed-manifest-parquet", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--node", action="append", required=True, metavar="NAME=WEIGHT")
    return parser


def main() -> int:
    args = build_parser().parse_args()
    manifest = prepare_weighted_shards(
        detection_csv=args.detection_csv,
        post_ids_path=args.post_ids,
        image_routes_parquet=args.image_routes_parquet,
        completed_manifest_parquet=args.completed_manifest_parquet,
        output_dir=args.output_dir,
        nodes=parse_node_specs(args.node),
    )
    print(json.dumps(manifest["totals"], ensure_ascii=False, sort_keys=True))
    for node in manifest["nodes"]:
        print(
            f"{node['name']}: posts={node['posts']} "
            f"remaining_images={node['remaining_images']} "
            f"estimated_seconds={node['estimated_seconds']:.2f}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
