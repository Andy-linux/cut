#!/usr/bin/env python3
"""Read-only verification for the current PornPics split delivery packages."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path

from refresh_split_delivery_packages import (
    DELIVERY_ROOT,
    EXPECTED_MAIN_SHA256,
    PUBLIC_BASE_URL,
    governed_files,
    run_7z,
    sha256_file,
    validate_docs,
    verify_extracted,
)


def verify_delivery(split_name: str, main_name: str, expected_hash: str) -> dict:
    delivery_dir = DELIVERY_ROOT / split_name
    main_path = delivery_dir / main_name
    main_hash = sha256_file(main_path)
    if main_hash != expected_hash:
        raise RuntimeError(f"{split_name} 主 Parquet 哈希漂移: {main_hash}")
    validate_docs(delivery_dir)

    manifest_path = delivery_dir / "MANIFEST.json"
    manifest_payload = manifest_path.read_bytes()
    manifest = json.loads(manifest_payload)
    if manifest["context"].get("public_base_url") != PUBLIC_BASE_URL:
        raise RuntimeError(f"{split_name} manifest public_base_url 不一致")

    actual_files = {
        path.relative_to(delivery_dir).as_posix(): path
        for path in governed_files(delivery_dir)
    }
    if set(actual_files) != set(manifest["files"]):
        raise RuntimeError(f"{split_name} manifest 受管文件集合不一致")
    for relative, metadata in manifest["files"].items():
        path = actual_files[relative]
        if path.stat().st_size != metadata["bytes"]:
            raise RuntimeError(f"{split_name}/{relative} 大小不一致")
        if sha256_file(path) != metadata["sha256"]:
            raise RuntimeError(f"{split_name}/{relative} SHA-256 不一致")

    archives = list(delivery_dir.glob("*.7z"))
    if len(archives) != 1:
        raise RuntimeError(f"{split_name} 预期恰好一个 7z")
    archive = archives[0]
    run_7z(["t", str(archive)])
    with tempfile.TemporaryDirectory(prefix=f"verify_{split_name}_") as temporary:
        extract_dir = Path(temporary)
        run_7z(["x", str(archive), f"-o{extract_dir}", "-y"])
        verify_extracted(extract_dir, manifest, manifest_payload)

    return {
        "main_parquet_sha256": main_hash,
        "manifest_file_count": len(manifest["files"]),
        "archive_member_count": len(manifest["files"]) + 1,
        "archive_sha256": sha256_file(archive),
        "public_base_url": manifest["context"]["public_base_url"],
    }


def main() -> int:
    results = {}
    for split_name, (main_name, expected_hash) in EXPECTED_MAIN_SHA256.items():
        results[split_name] = verify_delivery(split_name, main_name, expected_hash)
    print(json.dumps({"status": "ok", "deliveries": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
