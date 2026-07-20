import csv
import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from prepare_weighted_crop_shards import (
    NodeSpec,
    assign_posts_weighted,
    parse_node_specs,
    prepare_weighted_shards,
)


def test_assign_posts_weighted_is_deterministic_and_disjoint() -> None:
    nodes = [NodeSpec("fast", 2.0), NodeSpec("slow", 1.0)]
    workloads = {"10": 8, "20": 4, "30": 4, "40": 0}

    first = assign_posts_weighted(workloads, nodes)
    second = assign_posts_weighted(dict(reversed(list(workloads.items()))), nodes)

    assert first == second
    assert set(first) == set(workloads)
    assert set(first.values()) == {"fast", "slow"}
    for post_id in workloads:
        assert sum(first[post_id] == node.name for node in nodes) == 1


def test_assign_posts_weighted_distributes_zero_work_by_node_weight() -> None:
    nodes = [NodeSpec("fast", 2.0), NodeSpec("slow", 1.0)]
    assignments = assign_posts_weighted(
        {str(index): 0 for index in range(6)},
        nodes,
    )

    assert Counter(assignments.values()) == {"fast": 4, "slow": 2}


def test_assign_posts_weighted_distributes_zero_work_after_positive_work() -> None:
    nodes = [NodeSpec("fast", 2.0), NodeSpec("slow", 1.0)]
    workloads = {"heavy": 100, **{f"zero-{index}": 0 for index in range(6)}}
    assignments = assign_posts_weighted(workloads, nodes)
    zero_nodes = Counter(
        assignments[post_id] for post_id, work in workloads.items() if work == 0
    )

    assert zero_nodes == {"fast": 4, "slow": 2}


def test_parse_node_specs_rejects_duplicate_or_non_positive_weight() -> None:
    assert parse_node_specs(["node32=159", "node16=82"]) == [
        NodeSpec("node32", 159.0),
        NodeSpec("node16", 82.0),
    ]

    for invalid in (
        ["node=1", "node=2"],
        ["node=0"],
        ["node=-1"],
        ["bad/name=1"],
        ["missing"],
    ):
        try:
            parse_node_specs(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected invalid node specs to fail: {invalid}")


def _write_routes(path: Path) -> None:
    rows = [
        ("10", 0, True, 200),
        ("10", 2, True, 200),
        ("10", 3, True, 200),
        ("20", 0, True, 200),
        ("20", 1, True, 200),
        ("30", 0, False, 404),
        ("40", 0, True, 200),
        ("40", 1, True, 200),
        ("40", 2, True, 200),
        ("40", 3, True, 200),
    ]
    pq.write_table(
        pa.table(
            {
                "post_id": [row[0] for row in rows],
                "image_index": [row[1] for row in rows],
                "source_is_valid": [row[2] for row in rows],
                "source_http_status": [row[3] for row in rows],
            }
        ),
        path,
    )


def _write_completed(path: Path) -> None:
    pq.write_table(
        pa.table(
            {
                "post_id": ["10", "40"],
                "image_index": [0, 3],
                "new_r2_key": ["cut/10/0.webp", "cut/40/3.webp"],
            }
        ),
        path,
    )


def test_prepare_weighted_shards_preserves_rows_and_records_workload(
    tmp_path: Path,
) -> None:
    detection = tmp_path / "watermark_detection.csv"
    detection.write_text(
        "custom_id,has_watermark,bboxes\n"
        '10_0,true,"[[0,0,0.1,0.1]]"\n'
        "10_1,false,[]\n"
        "20_0,false,[]\n"
        "20_1,false,[]\n"
        "30_0,false,[]\n"
        "30_1,false,[]\n"
        "40_0,false,[]\n"
        "40_1,false,[]\n",
        encoding="utf-8",
    )
    post_ids = tmp_path / "post_ids.txt"
    post_ids.write_text("10\n20\n30\n40\n", encoding="utf-8")
    routes = tmp_path / "routes.parquet"
    completed = tmp_path / "completed.parquet"
    _write_routes(routes)
    _write_completed(completed)

    output = tmp_path / "shards"
    manifest = prepare_weighted_shards(
        detection_csv=detection,
        post_ids_path=post_ids,
        image_routes_parquet=routes,
        completed_manifest_parquet=completed,
        output_dir=output,
        nodes=[NodeSpec("fast", 2.0), NodeSpec("slow", 1.0)],
    )

    assigned_posts: dict[str, str] = {}
    all_detection_rows: dict[str, list[dict[str, str]]] = {}
    for node in ("fast", "slow"):
        node_dir = output / node
        node_posts = [
            line for line in (node_dir / "post_ids.txt").read_text().splitlines() if line
        ]
        with (node_dir / "watermark_detection.csv").open(
            "r", encoding="utf-8", newline=""
        ) as handle:
            rows = list(csv.DictReader(handle))
        assert {row["custom_id"].rsplit("_", 1)[0] for row in rows} == set(
            node_posts
        )
        for post_id in node_posts:
            assert post_id not in assigned_posts
            assigned_posts[post_id] = node
        for row in rows:
            all_detection_rows.setdefault(
                row["custom_id"].rsplit("_", 1)[0], []
            ).append(row)

    assert set(assigned_posts) == {"10", "20", "30", "40"}
    assert [row["custom_id"] for row in all_detection_rows["10"]] == ["10_0", "10_1"]
    assert manifest["totals"] == {
        "posts": 4,
        "detection_rows": 8,
        "route_images": 10,
        "protected_images": 2,
        "incomplete_posts": 1,
        "remaining_images": 8,
        "blocked_images": 1,
        "processable_images": 7,
    }
    assert sum(node["posts"] for node in manifest["nodes"]) == 4
    assert sum(node["remaining_images"] for node in manifest["nodes"]) == 8
    assert sum(node["blocked_images"] for node in manifest["nodes"]) == 1
    assert sum(node["processable_images"] for node in manifest["nodes"]) == 7

    on_disk = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    assert on_disk == manifest
    assert on_disk["inputs"]["detection_csv"]["sha256"]
    assert on_disk["nodes"][0]["outputs"]["detection_csv"]["sha256"]


def test_prepare_weighted_shards_rejects_duplicate_route_identity(tmp_path: Path) -> None:
    detection = tmp_path / "watermark_detection.csv"
    detection.write_text(
        "custom_id,has_watermark,bboxes\n10_0,false,[]\n10_1,false,[]\n",
        encoding="utf-8",
    )
    post_ids = tmp_path / "post_ids.txt"
    post_ids.write_text("10\n", encoding="utf-8")
    routes = tmp_path / "routes.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": ["10", "10"],
                "image_index": [0, 0],
                "source_is_valid": [True, True],
                "source_http_status": [200, 200],
            }
        ),
        routes,
    )
    completed = tmp_path / "completed.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": pa.array([], type=pa.string()),
                "image_index": pa.array([], type=pa.int64()),
                "new_r2_key": pa.array([], type=pa.string()),
            }
        ),
        completed,
    )

    with pytest.raises(ValueError, match="重复 identity"):
        prepare_weighted_shards(
            detection_csv=detection,
            post_ids_path=post_ids,
            image_routes_parquet=routes,
            completed_manifest_parquet=completed,
            output_dir=tmp_path / "shards",
            nodes=[NodeSpec("node", 1.0)],
        )


def test_prepare_weighted_shards_removes_staging_after_late_csv_error(
    tmp_path: Path,
) -> None:
    detection = tmp_path / "watermark_detection.csv"
    detection.write_text(
        "custom_id,has_watermark,bboxes\n"
        "10_0,false,[]\n"
        "invalid,false,[]\n",
        encoding="utf-8",
    )
    post_ids = tmp_path / "post_ids.txt"
    post_ids.write_text("10\n", encoding="utf-8")
    routes = tmp_path / "routes.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": ["10"],
                "image_index": [0],
                "source_is_valid": [True],
                "source_http_status": [200],
            }
        ),
        routes,
    )
    completed = tmp_path / "completed.parquet"
    pq.write_table(
        pa.table(
            {
                "post_id": pa.array([], type=pa.string()),
                "image_index": pa.array([], type=pa.int64()),
                "new_r2_key": pa.array([], type=pa.string()),
            }
        ),
        completed,
    )
    output = tmp_path / "shards"

    with pytest.raises(ValueError, match="custom_id"):
        prepare_weighted_shards(
            detection_csv=detection,
            post_ids_path=post_ids,
            image_routes_parquet=routes,
            completed_manifest_parquet=completed,
            output_dir=output,
            nodes=[NodeSpec("node", 1.0)],
        )

    assert not output.exists()
    assert list(tmp_path.glob(".shards.tmp-*")) == []
