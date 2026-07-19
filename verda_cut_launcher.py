"""Helpers for safely launching the Verda crop pipeline."""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping, Set
from io import StringIO
from pathlib import Path
from typing import Callable

from dotenv import dotenv_values

R2_REQUIRED_KEYS = {
    "R2_ACCOUNT_ID",
    "R2_ACCESS_KEY_ID",
    "R2_SECRET_ACCESS_KEY",
    "R2_BUCKET",
    "R2_ENDPOINT",
}
ExecFunction = Callable[[str, list[str], dict[str, str]], None]


def load_required_environment(path: Path, required_keys: Set[str]) -> dict[str, str]:
    """Load only the requested non-empty dotenv values from a mixed-format file."""
    selected_lines: list[str] = []
    for line in path.read_text(encoding="utf-8-sig").splitlines():
        stripped = line.strip()
        if any(
            stripped.startswith(f"{key}=")
            or stripped.startswith(f"export {key}=")
            for key in required_keys
        ):
            selected_lines.append(stripped)
    parsed = dotenv_values(stream=StringIO("\n".join(selected_lines)))
    missing = sorted(key for key in required_keys if not parsed.get(key))
    if missing:
        raise ValueError(f"missing required environment values: {', '.join(missing)}")
    return {key: str(parsed[key]) for key in required_keys}


def build_pipeline_environment(
    base_environment: Mapping[str, str],
    r2_environment: Mapping[str, str],
    runtime_environment: Mapping[str, str],
) -> dict[str, str]:
    """Build a child environment whose confirmations match the real R2 target."""
    result = dict(base_environment)
    result.update(runtime_environment)
    result.update(r2_environment)
    result["POST_CROP_EXPECTED_R2_BUCKET"] = r2_environment["R2_BUCKET"]
    result["POST_CROP_EXPECTED_R2_ENDPOINT"] = r2_environment["R2_ENDPOINT"]
    result["POST_CROP_EXPECTED_R2_PREFIX"] = "cut"
    return result


def launch_pipeline(
    deploy_root: Path,
    pipeline_args: list[str],
    *,
    base_environment: Mapping[str, str] | None = None,
    exec_function: ExecFunction = os.execvpe,
) -> None:
    """Parse deployment files and replace this process with the crop pipeline."""
    r2_environment = load_required_environment(
        deploy_root / "secrets/r2.env", R2_REQUIRED_KEYS
    )
    runtime_values = dotenv_values(deploy_root / "config/runtime.env")
    runtime_environment = {
        key: str(value) for key, value in runtime_values.items() if value
    }
    child_environment = build_pipeline_environment(
        os.environ if base_environment is None else base_environment,
        r2_environment,
        runtime_environment,
    )
    executable = str(deploy_root / ".venv/bin/python")
    argv = [
        executable,
        "-u",
        str(deploy_root / "app/post_crop_pipeline.py"),
        *pipeline_args,
    ]
    exec_function(executable, argv, child_environment)


if __name__ == "__main__":
    launch_pipeline(Path("/opt/pornpics-cut-700w"), sys.argv[1:])
