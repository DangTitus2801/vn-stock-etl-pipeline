"""Stdlib-only dbt subprocess runner with read-only project isolation."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping, Sequence
from pathlib import Path

_IGNORE_NAMES = {"dbt_packages", "target", "logs", ".user.yml"}


class DbtRunnerError(RuntimeError):
    """Raised when dbt deps or dbt execution exits with a non-zero code."""


def _resolve_dbt_bin(dbt_bin: str | None) -> str:
    candidate = dbt_bin or os.getenv("DBT_BIN")
    if candidate:
        return candidate
    found = shutil.which("dbt")
    if found:
        return found
    for exe_name in ("dbt", "dbt.exe"):
        sibling = Path(sys.executable).with_name(exe_name)
        if sibling.is_file():
            return str(sibling)
    return "dbt"


def _attach_packages(packages_dir: Path, dst_packages: Path) -> None:
    try:
        os.symlink(packages_dir, dst_packages, target_is_directory=True)
    except OSError:
        shutil.copytree(packages_dir, dst_packages)


def _exec_dbt(
    cmd: list[str],
    *,
    env: dict[str, str],
    workdir: Path,
    label: str | None = None,
) -> None:
    proc = subprocess.run(
        cmd,
        env=env,
        cwd=str(workdir),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        check=False,
    )
    if proc.stdout:
        sys.stderr.write(proc.stdout)
        sys.stderr.flush()
    if proc.returncode != 0:
        tail = (proc.stdout or "")[-1200:]
        cmd_label = label or " ".join(cmd[:2])
        raise DbtRunnerError(f"{cmd_label} failed with exit code {proc.returncode}: {tail}")


def run_dbt(
    subcommand: str,
    *,
    project_src: Path = Path("dbt_vn_stock"),
    packages_dir: Path | None = None,
    select: str | None = None,
    vars_dict: Mapping[str, object] | None = None,
    full_refresh: bool = False,
    extra_args: Sequence[str] = (),
    dbt_bin: str | None = None,
    connection_env: Mapping[str, str] | None = None,
) -> None:
    """Copy a dbt project to a temp directory, attach packages, and invoke dbt safely.

    ``subcommand`` may hold several tokens, e.g. ``"source freshness"``.
    ``connection_env`` overrides the inherited variables that ``profiles.yml`` reads.
    """
    if not project_src.is_dir():
        raise DbtRunnerError(f"dbt project directory does not exist: {project_src}")

    sub_tokens = subcommand.split()
    if not sub_tokens:
        raise DbtRunnerError("dbt subcommand must not be empty")
    executable = _resolve_dbt_bin(dbt_bin)
    env_pkg_raw = os.getenv("DBT_PACKAGES_DIR")
    resolved_pkg_dir = packages_dir or (Path(env_pkg_raw) if env_pkg_raw else None)

    with tempfile.TemporaryDirectory(prefix="dbt_work_") as tmp_root:
        tmp_path = Path(tmp_root)
        workdir = tmp_path / "project"
        target_dir = tmp_path / "target"
        log_dir = tmp_path / "logs"

        shutil.copytree(
            project_src,
            workdir,
            ignore=shutil.ignore_patterns(*_IGNORE_NAMES),
        )

        env = os.environ.copy()
        env.update(connection_env or {})
        env["DBT_PROFILES_DIR"] = str(workdir)
        env["DBT_TARGET_PATH"] = str(target_dir)
        env["DBT_LOG_PATH"] = str(log_dir)
        env["DBT_SEND_ANONYMOUS_USAGE_STATS"] = "false"

        if (
            resolved_pkg_dir is not None
            and resolved_pkg_dir.is_dir()
            and any(resolved_pkg_dir.iterdir())
        ):
            _attach_packages(resolved_pkg_dir, workdir / "dbt_packages")
        elif (workdir / "packages.yml").is_file() and sub_tokens[0] != "deps":
            _exec_dbt(
                [
                    executable,
                    "deps",
                    "--project-dir",
                    str(workdir),
                    "--profiles-dir",
                    str(workdir),
                ],
                env=env,
                workdir=workdir,
            )

        cmd = [
            executable,
            *sub_tokens,
            "--project-dir",
            str(workdir),
            "--profiles-dir",
            str(workdir),
        ]
        if select:
            cmd.extend(["--select", select])
        if full_refresh:
            cmd.append("--full-refresh")
        if vars_dict:
            cmd.extend(["--vars", json.dumps(dict(vars_dict), separators=(",", ":"))])
        cmd.extend(extra_args)

        _exec_dbt(
            cmd,
            env=env,
            workdir=workdir,
            label=f"{executable} {' '.join(sub_tokens)}",
        )
