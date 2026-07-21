#!/usr/bin/env python3
"""Refresh PornPics split delivery manifests and self-contained 7z archives."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from datetime import UTC, datetime
from pathlib import Path


DELIVERY_ROOT = Path(r"F:\mikomiko\2.5数据标注\输入名单\pornpics")
AUDIT_ROOT = (
    Path(r"F:\mikomiko\cut-codex-r2-audit")
    / "output"
    / "split_delivery_canonical_label_fix_20260721"
)
SEVEN_ZIP = Path(r"C:\Program Files\7-Zip\7z.exe")
PUBLIC_BASE_URL = "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
EXPECTED_MAIN_SHA256 = {
    "split1_20260720": (
        "pornpics_split1_cut_record_images_20260720.parquet",
        "ab825cb1bf9419767b11111c363225d1cd58cc7effb46ebad1c7f53a517025f0",
    ),
    "split2_20260720": (
        "pornpics_split2_cut_record_images_20260720.parquet",
        "e6ce3788394fdab73427ecbf564fb8e0e27957b110788add1d8d33b12e11ddd0",
    ),
    "split3_20260720": (
        "pornpics_split3_cut_record_images_20260720.parquet",
        "e18e3dd14a02d20a62f9fa6d4ef9bcd5f897a7bd0b9e601031166d54c3530d36",
    ),
}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def governed_files(delivery_dir: Path) -> list[Path]:
    """Return package files governed by MANIFEST, excluding archives and itself."""
    return [
        path
        for path in sorted(delivery_dir.rglob("*"))
        if path.is_file()
        and path.name != "MANIFEST.json"
        and path.suffix.lower() != ".7z"
    ]


def validate_docs(delivery_dir: Path) -> None:
    for name in (
        "README.md",
        "SCHEMA.md",
        "selection_and_completion_logic_20260720.md",
    ):
        text = (delivery_dir / name).read_text(encoding="utf-8")
        if "post_labels.normalized_label" not in text:
            raise RuntimeError(f"{delivery_dir.name}/{name} 缺 normalized_label 契约")
        if "lower(trim(label_value))" not in text:
            raise RuntimeError(f"{delivery_dir.name}/{name} 缺 lower/trim 契约")
        if "原生 `list<string>`" in text:
            raise RuntimeError(f"{delivery_dir.name}/{name} 仍含错误原生字段说明")
        if "pornstar-data.mikolab.bid" in text:
            raise RuntimeError(f"{delivery_dir.name}/{name} 仍含错误 URL base")


def refresh_manifest(delivery_dir: Path) -> tuple[dict[str, object], bytes]:
    manifest_path = delivery_dir / "MANIFEST.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    context = manifest.get("context")
    if not isinstance(context, dict):
        raise RuntimeError(f"{manifest_path} 缺 context")
    context["public_base_url"] = PUBLIC_BASE_URL
    files: dict[str, dict[str, object]] = {}
    for path in governed_files(delivery_dir):
        relative = path.relative_to(delivery_dir).as_posix()
        files[relative] = {
            "bytes": path.stat().st_size,
            "sha256": sha256_file(path),
        }
    manifest["created_at_utc"] = utc_now()
    manifest["files"] = files
    payload = (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode()
    temporary = manifest_path.with_suffix(".json.tmp")
    temporary.write_bytes(payload)
    os.replace(temporary, manifest_path)
    return manifest, payload


def run_7z(arguments: list[str], *, cwd: Path | None = None) -> str:
    completed = subprocess.run(
        [str(SEVEN_ZIP), *arguments],
        cwd=cwd,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    if completed.returncode != 0:
        raise RuntimeError(
            f"7-Zip exit={completed.returncode}\n{completed.stdout}\n{completed.stderr}"
        )
    return completed.stdout


def verify_extracted(
    extract_dir: Path,
    manifest: dict[str, object],
    manifest_payload: bytes,
) -> None:
    expected = set(manifest["files"])
    expected.add("MANIFEST.json")
    actual = {
        path.relative_to(extract_dir).as_posix()
        for path in extract_dir.rglob("*")
        if path.is_file()
    }
    if actual != expected:
        raise RuntimeError(
            f"压缩包成员不一致 missing={sorted(expected - actual)} "
            f"extra={sorted(actual - expected)}"
        )
    if (extract_dir / "MANIFEST.json").read_bytes() != manifest_payload:
        raise RuntimeError("压缩包内 MANIFEST.json 与交付目录不一致")
    for relative, metadata in manifest["files"].items():
        path = extract_dir / relative
        if path.stat().st_size != metadata["bytes"]:
            raise RuntimeError(f"压缩包成员大小不一致: {relative}")
        if sha256_file(path) != metadata["sha256"]:
            raise RuntimeError(f"压缩包成员哈希不一致: {relative}")


def rebuild_archive(
    delivery_dir: Path,
    manifest: dict[str, object],
    manifest_payload: bytes,
    backup_dir: Path,
) -> dict[str, object]:
    archives = list(delivery_dir.glob("*.7z"))
    if len(archives) != 1:
        raise RuntimeError(f"{delivery_dir} 预期恰好一个 7z，实际 {len(archives)}")
    archive = archives[0]
    backup = backup_dir / archive.name
    shutil.copy2(archive, backup)
    old_hash = sha256_file(backup)

    temporary_archive = backup_dir / f".{archive.name}.building"
    members = sorted(manifest["files"])
    members.append("MANIFEST.json")
    run_7z(["a", "-t7z", "-mx=5", str(temporary_archive), *members], cwd=delivery_dir)
    run_7z(["t", str(temporary_archive)])

    with tempfile.TemporaryDirectory(
        prefix=f"verify_{delivery_dir.name}_",
        dir=backup_dir,
    ) as temporary_directory:
        extract_dir = Path(temporary_directory)
        run_7z(["x", str(temporary_archive), f"-o{extract_dir}", "-y"])
        verify_extracted(extract_dir, manifest, manifest_payload)

    os.replace(temporary_archive, archive)
    return {
        "archive": str(archive),
        "original_backup": str(backup),
        "original_sha256": old_hash,
        "refreshed_sha256": sha256_file(archive),
        "member_count": len(members),
    }


def main() -> int:
    if not SEVEN_ZIP.is_file():
        raise FileNotFoundError(SEVEN_ZIP)
    if AUDIT_ROOT.exists():
        raise FileExistsError(f"拒绝覆盖已有审计目录: {AUDIT_ROOT}")
    backup_dir = AUDIT_ROOT / "original_archives"
    backup_dir.mkdir(parents=True)

    results: dict[str, object] = {
        "generated_at_utc": utc_now(),
        "public_base_url": PUBLIC_BASE_URL,
        "deliveries": {},
    }
    for split_name, (main_name, expected_hash) in EXPECTED_MAIN_SHA256.items():
        delivery_dir = DELIVERY_ROOT / split_name
        main_path = delivery_dir / main_name
        actual_hash = sha256_file(main_path)
        if actual_hash != expected_hash:
            raise RuntimeError(
                f"{split_name} 主 Parquet 哈希漂移: {actual_hash} != {expected_hash}"
            )
        validate_docs(delivery_dir)
        shutil.copy2(
            delivery_dir / "MANIFEST.json",
            AUDIT_ROOT / f"{split_name}.MANIFEST.before.json",
        )
        manifest, manifest_payload = refresh_manifest(delivery_dir)
        archive_result = rebuild_archive(
            delivery_dir,
            manifest,
            manifest_payload,
            backup_dir,
        )
        results["deliveries"][split_name] = {
            "main_parquet": str(main_path),
            "main_parquet_sha256": actual_hash,
            "manifest_file_count": len(manifest["files"]),
            "public_base_url": manifest["context"]["public_base_url"],
            **archive_result,
        }

    result_path = AUDIT_ROOT / "refresh_result.json"
    result_path.write_text(
        json.dumps(results, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(result_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
