"""Unit tests for temp-isolated dbt runner and CLI dbt command."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from vn_stock_etl import cli
from vn_stock_etl.orchestration.dbt_runner import DbtRunnerError, run_dbt


def _make_fake_dbt_project(root: Path) -> Path:
    proj = root / "dbt_vn_stock"
    (proj / "models").mkdir(parents=True)
    (proj / "target").mkdir(parents=True)
    (proj / "logs").mkdir(parents=True)
    (proj / "dbt_packages" / "stale").mkdir(parents=True)
    (proj / "dbt_project.yml").write_text("name: vn_stock_etl\n", encoding="utf-8")
    (proj / "packages.yml").write_text("packages: []\n", encoding="utf-8")
    (proj / "profiles.yml").write_text("vn_stock_etl: {}\n", encoding="utf-8")
    (proj / "models" / "dummy.sql").write_text("select 1\n", encoding="utf-8")
    (proj / "target" / "artifact.txt").write_text("stale", encoding="utf-8")
    (proj / "logs" / "dbt.log").write_text("stale", encoding="utf-8")
    return proj


def test_run_dbt_isolates_workdir_links_packages_and_passes_vars(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    pkg_dir = tmp_path / "prebuilt_packages"
    (pkg_dir / "dbt_utils").mkdir(parents=True)
    (pkg_dir / "dbt_utils" / "dbt_project.yml").write_text("name: dbt_utils\n", encoding="utf-8")

    captured: list[dict[str, Any]] = []

    def fake_run(
        cmd: list[str],
        *,
        env: dict[str, str],
        cwd: str,
        stdout: Any,
        stderr: Any,
        text: bool,
        check: bool,
    ) -> subprocess.CompletedProcess[str]:
        workdir = Path(cwd)
        captured.append(
            {
                "cmd": cmd,
                "env": env,
                "cwd": workdir,
                "has_dbt_utils": (workdir / "dbt_packages" / "dbt_utils").is_dir(),
                "has_stale_target": (workdir / "target").exists(),
                "has_stale_pkg": (workdir / "dbt_packages" / "stale").exists(),
            }
        )
        return subprocess.CompletedProcess(cmd, 0, stdout="dbt ok\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    run_dbt(
        "build",
        project_src=proj,
        packages_dir=pkg_dir,
        select="+tag:silver",
        vars_dict={"recompute_from_date": "2026-12-01", "full_refresh_symbols": ["FPT"]},
        dbt_bin="/opt/venvs/dbt/bin/dbt",
        connection_env={"PG_DATABASE": "from_settings"},
    )

    assert len(captured) == 1
    call = captured[0]
    workdir = call["cwd"]
    assert workdir != proj
    assert call["has_dbt_utils"] is True
    assert call["has_stale_target"] is False
    assert call["has_stale_pkg"] is False
    assert call["cmd"][:2] == ["/opt/venvs/dbt/bin/dbt", "build"]
    assert "--project-dir" in call["cmd"]
    assert "--profiles-dir" in call["cmd"]
    assert "--select" in call["cmd"]
    assert "+tag:silver" in call["cmd"]
    vars_idx = call["cmd"].index("--vars")
    assert json.loads(call["cmd"][vars_idx + 1]) == {
        "recompute_from_date": "2026-12-01",
        "full_refresh_symbols": ["FPT"],
    }
    assert call["env"]["PG_DATABASE"] == "from_settings"
    assert call["env"]["DBT_PROFILES_DIR"] == str(workdir)
    assert call["env"]["DBT_TARGET_PATH"] != str(proj / "target")
    assert call["env"]["DBT_LOG_PATH"] != str(proj / "logs")
    assert call["env"]["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"


def test_run_dbt_falls_back_to_dbt_deps_when_packages_dir_absent(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    empty_pkgs = tmp_path / "empty_pkgs"
    empty_pkgs.mkdir()
    commands: list[list[str]] = []

    def fake_run(
        cmd: list[str],
        *,
        env: dict[str, str],
        cwd: str,
        stdout: Any,
        stderr: Any,
        text: bool,
        check: bool,
    ) -> subprocess.CompletedProcess[str]:
        _ = (env, cwd, stdout, stderr, text, check)
        commands.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    run_dbt("run", project_src=proj, packages_dir=empty_pkgs, dbt_bin="dbt")
    assert [c[1] for c in commands] == ["deps", "run"]


def test_run_dbt_raises_on_nonzero_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    pkg_dir = tmp_path / "pkgs"
    (pkg_dir / "dbt_utils").mkdir(parents=True)

    def fake_run(*_args: Any, **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(["dbt", "test"], 1, stdout="1 failure\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    with pytest.raises(DbtRunnerError, match="exit code 1"):
        run_dbt("test", project_src=proj, packages_dir=pkg_dir, dbt_bin="dbt")


def test_cli_dbt_validates_symbols_and_recompute_date(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")

    calls: list[dict[str, Any]] = []

    def fake_run_dbt(subcommand: str, **kwargs: Any) -> None:
        calls.append({"subcommand": subcommand, **kwargs})

    monkeypatch.setattr(cli, "run_dbt", fake_run_dbt)

    rc = cli.main(
        [
            "dbt",
            "--cmd",
            "build",
            "--select",
            "tag:silver",
            "--recompute-from",
            "2026-11-20",
            "--full-refresh-symbols",
            '["FPT","VCB"]',
            "--project-dir",
            str(proj),
        ]
    )
    assert rc == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out["status"] == "ok"
    assert out["full_refresh_symbols"] == ["FPT", "VCB"]
    assert calls[0]["vars_dict"]["recompute_from_date"] == "2026-11-20"
    assert calls[0]["vars_dict"]["full_refresh_symbols"] == ["FPT", "VCB"]
    assert calls[0]["connection_env"]["PG_DATABASE"] == "db"

    with pytest.raises(ValueError, match="ticker"):
        cli.main(
            [
                "dbt",
                "--cmd",
                "run",
                "--full-refresh-symbols",
                '["FPT;DROP TABLE"]',
                "--project-dir",
                str(proj),
            ]
        )

    with pytest.raises(ValueError):
        cli.main(
            [
                "dbt",
                "--cmd",
                "run",
                "--recompute-from",
                "not-a-date",
                "--project-dir",
                str(proj),
            ]
        )
    assert os.environ.get("PG_DSN")


def test_run_dbt_splits_multi_token_subcommand(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    pkg_dir = tmp_path / "pkgs"
    (pkg_dir / "dbt_utils").mkdir(parents=True)
    commands: list[list[str]] = []

    def fake_run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[str]:
        commands.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_run)

    run_dbt("source freshness", project_src=proj, packages_dir=pkg_dir, dbt_bin="dbt")
    assert commands[0][:3] == ["dbt", "source", "freshness"]

    with pytest.raises(DbtRunnerError, match="empty"):
        run_dbt("  ", project_src=proj, packages_dir=pkg_dir, dbt_bin="dbt")


@pytest.mark.parametrize(("mode", "expect_call"), [("live", True), ("fixture", False)])
def test_cli_dbt_freshness_runs_live_and_skips_fixture(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    mode: str,
    expect_call: bool,
) -> None:
    proj = _make_fake_dbt_project(tmp_path)
    monkeypatch.setenv("S3_ACCESS_KEY", "test")
    monkeypatch.setenv("S3_SECRET_KEY", "test")
    monkeypatch.setenv("PG_DSN", "postgresql://u:p@127.0.0.1:5432/db")
    monkeypatch.setenv("DATA_SOURCE_MODE", mode)

    calls: list[dict[str, Any]] = []

    def fake_run_dbt(subcommand: str, **kwargs: Any) -> None:
        calls.append({"subcommand": subcommand, **kwargs})

    monkeypatch.setattr(cli, "run_dbt", fake_run_dbt)

    rc = cli.main(["dbt", "--cmd", "freshness", "--project-dir", str(proj)])
    assert rc == 0
    out = json.loads(capsys.readouterr().out.strip())
    assert out["select"] == "source:bronze_raw"
    if expect_call:
        assert out["status"] == "ok"
        assert calls[0]["subcommand"] == "source freshness"
        assert calls[0]["select"] == "source:bronze_raw"
        assert "full_refresh" not in calls[0]
    else:
        assert out["status"] == "skipped"
        assert calls == []
