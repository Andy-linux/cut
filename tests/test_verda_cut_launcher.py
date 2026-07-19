from pathlib import Path

import pytest

from verda_cut_launcher import (
    build_pipeline_environment,
    launch_pipeline,
    load_required_environment,
)


def test_load_required_environment_ignores_human_readable_labels(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    env_path = tmp_path / "mixed.env"
    env_path.write_text(
        "token: human-readable-token\n"
        "bucket-name: human-readable-bucket\n"
        "\n"
        "R2_ACCOUNT_ID=account\n"
        "R2_ACCESS_KEY_ID=access\n"
        "R2_SECRET_ACCESS_KEY=secret\n"
        "R2_BUCKET=target-bucket\n"
        "R2_ENDPOINT=https://endpoint.example\n",
        encoding="utf-8",
    )

    values = load_required_environment(
        env_path,
        {
            "R2_ACCOUNT_ID",
            "R2_ACCESS_KEY_ID",
            "R2_SECRET_ACCESS_KEY",
            "R2_BUCKET",
            "R2_ENDPOINT",
        },
    )

    assert values == {
        "R2_ACCOUNT_ID": "account",
        "R2_ACCESS_KEY_ID": "access",
        "R2_SECRET_ACCESS_KEY": "secret",
        "R2_BUCKET": "target-bucket",
        "R2_ENDPOINT": "https://endpoint.example",
    }
    assert not caplog.records


def test_load_required_environment_rejects_missing_value(tmp_path: Path) -> None:
    env_path = tmp_path / "missing.env"
    env_path.write_text("R2_BUCKET=\n", encoding="utf-8")

    with pytest.raises(ValueError, match="R2_BUCKET"):
        load_required_environment(env_path, {"R2_BUCKET"})


def test_build_pipeline_environment_binds_expected_destination() -> None:
    result = build_pipeline_environment(
        {"PATH": "/usr/bin"},
        {
            "R2_BUCKET": "target-bucket",
            "R2_ENDPOINT": "https://endpoint.example",
            "R2_ACCESS_KEY_ID": "access",
            "R2_SECRET_ACCESS_KEY": "secret",
            "R2_ACCOUNT_ID": "account",
        },
        {"POST_CROP_PROCESS_WORKERS": "30"},
    )

    assert result["POST_CROP_EXPECTED_R2_BUCKET"] == "target-bucket"
    assert result["POST_CROP_EXPECTED_R2_ENDPOINT"] == "https://endpoint.example"
    assert result["POST_CROP_EXPECTED_R2_PREFIX"] == "cut"
    assert result["POST_CROP_PROCESS_WORKERS"] == "30"


def test_launch_pipeline_executes_pinned_app_with_parsed_environment(
    tmp_path: Path,
) -> None:
    (tmp_path / "secrets").mkdir()
    (tmp_path / "config").mkdir()
    (tmp_path / "secrets" / "r2.env").write_text(
        "token: ignored\n"
        "R2_ACCOUNT_ID=account\n"
        "R2_ACCESS_KEY_ID=access\n"
        "R2_SECRET_ACCESS_KEY=secret\n"
        "R2_BUCKET=target-bucket\n"
        "R2_ENDPOINT=https://endpoint.example\n",
        encoding="utf-8",
    )
    (tmp_path / "config" / "runtime.env").write_text(
        "POST_CROP_PROCESS_WORKERS=30\nPOST_CROP_RUN_ID=\n",
        encoding="utf-8",
    )
    captured: dict[str, object] = {}

    def fake_exec(
        executable: str, argv: list[str], environment: dict[str, str]
    ) -> None:
        captured.update(
            executable=executable,
            argv=argv,
            environment=environment,
        )

    launch_pipeline(
        tmp_path,
        ["--dry-run"],
        base_environment={"PATH": "/usr/bin"},
        exec_function=fake_exec,
    )

    assert captured["executable"] == str(tmp_path / ".venv/bin/python")
    assert captured["argv"] == [
        str(tmp_path / ".venv/bin/python"),
        "-u",
        str(tmp_path / "app/post_crop_pipeline.py"),
        "--dry-run",
    ]
    environment = captured["environment"]
    assert isinstance(environment, dict)
    assert environment["R2_BUCKET"] == "target-bucket"
    assert environment["POST_CROP_PROCESS_WORKERS"] == "30"
    assert "POST_CROP_RUN_ID" not in environment
