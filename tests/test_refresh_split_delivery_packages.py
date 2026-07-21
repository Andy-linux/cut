from pathlib import Path

import pytest

from refresh_split_delivery_packages import governed_files, validate_docs


def test_governed_files_excludes_manifest_and_archive(tmp_path: Path) -> None:
    (tmp_path / "README.md").write_text("ok", encoding="utf-8")
    (tmp_path / "MANIFEST.json").write_text("{}", encoding="utf-8")
    (tmp_path / "delivery.7z").write_bytes(b"archive")
    audit = tmp_path / "_internal_audit"
    audit.mkdir()
    (audit / "evidence.json").write_text("{}", encoding="utf-8")

    assert [path.relative_to(tmp_path).as_posix() for path in governed_files(tmp_path)] == [
        "_internal_audit/evidence.json",
        "README.md",
    ]


def test_validate_docs_accepts_canonical_lowercase_contract(tmp_path: Path) -> None:
    text = (
        "post_labels.normalized_label uses lower(trim(label_value)); "
        "https://pornpics-cropped-v1i1n8i5spe95x.cdnbox8.com/"
    )
    for name in (
        "README.md",
        "SCHEMA.md",
        "selection_and_completion_logic_20260720.md",
    ):
        (tmp_path / name).write_text(text, encoding="utf-8")

    validate_docs(tmp_path)


def test_validate_docs_rejects_old_native_wording(tmp_path: Path) -> None:
    text = "post_labels.normalized_label lower(trim(label_value)) 原生 `list<string>`"
    for name in (
        "README.md",
        "SCHEMA.md",
        "selection_and_completion_logic_20260720.md",
    ):
        (tmp_path / name).write_text(text, encoding="utf-8")

    with pytest.raises(RuntimeError, match="错误原生字段说明"):
        validate_docs(tmp_path)
