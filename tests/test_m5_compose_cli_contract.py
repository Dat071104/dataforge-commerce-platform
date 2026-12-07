"""Compose CLI flag contract tests for M5 soak bootstrap and build self-test."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from deploy.airflow_vm.m5_soak import bootstrap_soak
from tests.test_m5_soak_bootstrap_start import (
    _install_fake_local_mounts,
    _install_fake_metadata_and_secrets,
    _RuntimeReached,
)

ROOT = Path(__file__).resolve().parents[1]
FIXTURE_PATH = ROOT / "tests" / "fixtures" / "docker_compose_v2_40_3_flags.yaml"
BUILD_SCRIPT_PATH = ROOT / "deploy" / "airflow_vm" / "m5_soak" / "build_images.sh"
COMPOSE_SOAK_PATH = ROOT / "deploy" / "airflow_vm" / "m5_soak" / "compose.soak.yaml"


def _load_flag_allowlist() -> dict[str, Any]:
    data = yaml.safe_load(FIXTURE_PATH.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _parse_compose_argv(
    argv: list[str],
    allowlist: dict[str, Any],
) -> tuple[str, list[str], list[str]]:
    """Split a `docker compose ...` argv into (subcommand, subcmd_flags, remainder)."""
    assert argv[:2] == ["docker", "compose"], f"Expected docker compose argv, got {argv!r}"
    top_value_flags = set(allowlist["top_level_value_flags"])
    top_bool_flags = set(allowlist["top_level_bool_flags"])
    subcommands = allowlist["subcommands"]

    idx = 2
    while idx < len(argv):
        token = argv[idx]
        if token in top_value_flags:
            idx += 2
            continue
        if token in top_bool_flags:
            idx += 1
            continue
        if token.startswith("-"):
            raise AssertionError(f"Unexpected top-level docker compose flag {token!r} in {argv!r}")
        break

    assert idx < len(argv), f"Missing subcommand in {argv!r}"
    subcommand = argv[idx]
    assert subcommand in subcommands, f"Subcommand {subcommand!r} missing from allowlist: {argv!r}"
    spec = subcommands[subcommand]
    allowed_bool = set(spec["bool_flags"])
    allowed_value = set(spec["value_flags"])

    idx += 1
    sub_flags: list[str] = []
    while idx < len(argv):
        token = argv[idx]
        if not token.startswith("-"):
            break
        flag_name = token.split("=", 1)[0]
        if flag_name in allowed_bool:
            sub_flags.append(flag_name)
            idx += 1
            continue
        if flag_name in allowed_value:
            sub_flags.append(flag_name)
            idx += 1 if "=" in token else 2
            continue
        raise AssertionError(
            f"Unsupported flag {token!r} for `docker compose {subcommand}` in {argv!r}"
        )

    return subcommand, sub_flags, argv[idx:]


def _collect_bootstrap_compose_argvs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> list[list[str]]:
    """Exercise runtime _start(), _stop(), selftest success, and selftest failure paths."""
    collected: list[list[str]] = []
    image = (
        "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:"
        + "a" * 64
    )
    with monkeypatch.context() as ctx:
        _install_fake_metadata_and_secrets(ctx, image=image)
        runtime_tmp = tmp_path / "runtime"
        runtime_tmp.mkdir(parents=True, exist_ok=True)
        secret_dir = _install_fake_local_mounts(ctx, runtime_tmp)

        def fake_runtime_run(
            command: list[str],
            *,
            check: bool,
            env: dict[str, str],
            capture_output: bool = False,
            text: bool = False,
        ) -> SimpleNamespace:
            del check, env, capture_output, text
            collected.append(list(command))
            if "airflow-api-server" in command:
                raise _RuntimeReached
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        ctx.setattr(bootstrap_soak.subprocess, "run", fake_runtime_run)
        try:
            with pytest.raises(_RuntimeReached):
                bootstrap_soak._start()
        finally:
            bootstrap_soak._remove_secret_files(secret_dir)
        bootstrap_soak._stop()

        compose_file = tmp_path / "compose.soak.yaml"
        compose_file.write_text("services:\n  postgres: {}\n", encoding="utf-8")
        override_file = tmp_path / "compose.selftest.override.yaml"
        override_file.write_text("services:\n  postgres:\n    logging: {}\n", encoding="utf-8")
        selftest_args_base = [
            "bootstrap_soak.py",
            "selftest",
            "--project-id",
            "example-project",
            "--run-token",
            "m5token1",
            "--email",
            "dataforge-m5-airflow-m5token1" + chr(64) + "example-project.iam.gserviceaccount.com",
            "--image",
            image,
            "--head-sha",
            "c" * 40,
            "--compose-file",
            str(compose_file),
            "--override-file",
            str(override_file),
        ]

        # Selftest happy path (collects up, exec pg_isready, run airflow-init, run airflow-scheduler, down --volumes).
        ctx.setattr(
            bootstrap_soak.sys,
            "argv",
            [*selftest_args_base, "--work-dir", str(tmp_path / "selftest_ok")],
        )
        assert bootstrap_soak.main() == 0

        # Selftest failure path (additionally collects ps -a and logs --no-color --tail 80 before down).
        def fake_selftest_fail_run(
            command: list[str],
            *,
            check: bool,
            env: dict[str, str],
            capture_output: bool = False,
            text: bool = False,
        ) -> SimpleNamespace:
            del check, env, capture_output, text
            collected.append(list(command))
            if "airflow-init" in command:
                return SimpleNamespace(returncode=1, stdout="", stderr="simulated init error")
            return SimpleNamespace(returncode=0, stdout="", stderr="")

        ctx.setattr(bootstrap_soak.subprocess, "run", fake_selftest_fail_run)
        ctx.setattr(
            bootstrap_soak.sys,
            "argv",
            [*selftest_args_base, "--work-dir", str(tmp_path / "selftest_fail")],
        )
        assert bootstrap_soak.main() == 1
    return collected


def test_m5_compose_argvs_match_pinned_2_40_3_allowlist(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    allowlist = _load_flag_allowlist()
    argvs = _collect_bootstrap_compose_argvs(monkeypatch, tmp_path)

    # Also validate the build_images.sh shell fallback `docker compose ... down` command.
    build_text = BUILD_SCRIPT_PATH.read_text(encoding="utf-8")
    fallback_match = re.search(
        r"docker compose -p [^\n]+ down --remove-orphans --volumes",
        build_text,
    )
    assert fallback_match is not None
    argvs.append(fallback_match.group(0).split())

    seen_subcommands: set[str] = set()
    for argv in argvs:
        subcommand, sub_flags, remainder = _parse_compose_argv(argv, allowlist)
        seen_subcommands.add(subcommand)
        if subcommand == "run":
            assert "--no-build" not in sub_flags
        if subcommand == "exec":
            assert "-T" in sub_flags
            assert ["-h", "127.0.0.1", "-p", "5432"] == remainder[2:6]

    assert seen_subcommands == {"up", "run", "exec", "down", "ps", "logs"}


class _ComposeYamlLoader(yaml.SafeLoader):
    """YAML loader treating Compose `!override` tags as standard mappings."""


_ComposeYamlLoader.add_constructor(
    "!override",
    lambda loader, node: loader.construct_mapping(node),
)


def _selftest_service_from_bootstrap() -> str:
    """Derive the service name running `airflow dags test` directly from bootstrap_soak."""
    cmd = bootstrap_soak._build_dry_run_dag_test_command("2026-12-05T02:00:00+00:00")
    subcommand, _sub_flags, remainder = _parse_compose_argv(
        ["docker", "compose", *cmd],
        _load_flag_allowlist(),
    )
    assert subcommand == "run"
    assert remainder and not remainder[0].startswith("-")
    return remainder[0]


def _generate_selftest_override_from_build_script(output_path: Path) -> Path:
    """Execute the exact compose.selftest.override.yaml generator block from build_images.sh."""
    build_text = BUILD_SCRIPT_PATH.read_text(encoding="utf-8")
    match = re.search(
        r'python3 - "\$override_file" <<\'PY\'\r?\n(.*?)\r?\nPY',
        build_text,
        flags=re.S,
    )
    assert match is not None, "Selftest override generator block missing from build_images.sh"
    subprocess.run(
        [sys.executable, "-c", match.group(1), str(output_path)],
        check=True,
    )
    return output_path


def test_selftest_override_sets_deadline_flag_only_on_dags_test_service_yaml(
    tmp_path: Path,
) -> None:
    """Pure-YAML check: base runtime sets no selftest flag; override targets only dags-test service."""
    target_service = _selftest_service_from_bootstrap()
    base_doc = yaml.safe_load(COMPOSE_SOAK_PATH.read_text(encoding="utf-8"))
    assert "version" not in base_doc
    for svc, cfg in base_doc["services"].items():
        env = cfg.get("environment") or {}
        assert "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE" not in env, f"base service {svc} leaked selftest flag"

    override_path = _generate_selftest_override_from_build_script(
        tmp_path / "compose.selftest.override.yaml"
    )
    override_doc = yaml.load(override_path.read_text(encoding="utf-8"), Loader=_ComposeYamlLoader)
    override_services = override_doc["services"]
    assert target_service in override_services
    assert (
        override_services[target_service]["environment"]["DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE"]
        == "1"
    )
    for svc, cfg in override_services.items():
        if svc == target_service:
            continue
        env = cfg.get("environment") or {}
        assert "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE" not in env, (
            f"non-target selftest override service {svc} unexpectedly sets selftest flag"
        )


def _resolve_compose_cli_or_fail_or_skip() -> list[str]:
    docker_bin = shutil.which("docker")
    if docker_bin:
        probe = subprocess.run(
            [docker_bin, "compose", "version"],
            check=False,
            capture_output=True,
            text=True,
        )
        if probe.returncode == 0:
            return [docker_bin, "compose"]
    if os.environ.get("REQUIRE_COMPOSE_CLI_TESTS") == "1":
        pytest.fail("REQUIRE_COMPOSE_CLI_TESTS=1 but `docker compose` CLI is unavailable")
    pytest.skip("docker compose CLI unavailable; set REQUIRE_COMPOSE_CLI_TESTS=1 to enforce")


def test_compose_cli_requirement_fails_loudly_when_enforced_and_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REQUIRE_COMPOSE_CLI_TESTS", "1")
    monkeypatch.setattr(shutil, "which", lambda _cmd: None)
    with pytest.raises(pytest.fail.Exception, match="REQUIRE_COMPOSE_CLI_TESTS=1"):
        _resolve_compose_cli_or_fail_or_skip()


@pytest.mark.compose_cli
def test_compose_cli_dry_run_and_help_validate_m5_argvs(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    compose_cmd = _resolve_compose_cli_or_fail_or_skip()
    allowlist = _load_flag_allowlist()

    tiny_compose = tmp_path / "compose.tiny.yaml"
    tiny_compose.write_text(
        "services:\n"
        "  postgres:\n"
        "    image: alpine:3.19\n"
        "  airflow-init:\n"
        "    image: alpine:3.19\n"
        "  airflow-api-server:\n"
        "    image: alpine:3.19\n"
        "  airflow-scheduler:\n"
        "    image: alpine:3.19\n"
        "  airflow-dag-processor:\n"
        "    image: alpine:3.19\n"
        "  airflow-triggerer:\n"
        "    image: alpine:3.19\n",
        encoding="utf-8",
    )

    # Verify every subcommand flag documented in the allowlist exists in local `docker compose <subcmd> --help`.
    for subcmd, spec in allowlist["subcommands"].items():
        help_res = subprocess.run(
            [*compose_cmd, subcmd, "--help"],
            check=True,
            capture_output=True,
            text=True,
        )
        for flag in [*spec["bool_flags"], *spec["value_flags"]]:
            assert flag in help_res.stdout, f"{flag} missing from `docker compose {subcmd} --help`"

    # Negative check: `docker compose run --no-build` fails CLI parsing with unknown flag.
    bad_run = subprocess.run(
        [*compose_cmd, "--dry-run", "-f", str(tiny_compose), "run", "--rm", "--no-deps", "--no-build", "airflow-init"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert bad_run.returncode != 0
    assert "unknown flag: --no-build" in (bad_run.stdout + bad_run.stderr)

    # Dry-run every argv built by bootstrap_soak.py against the tiny fixture compose file.
    raw_argvs = _collect_bootstrap_compose_argvs(monkeypatch, tmp_path / "collect")
    for raw in raw_argvs:
        subcmd, _sub_flags, _rem = _parse_compose_argv(raw, allowlist)
        # Re-point --file / --project-directory to tiny_compose while preserving exact subcommand + flags + args.
        sub_idx = raw.index(subcmd)
        dry_cmd = [*compose_cmd, "--dry-run", "-f", str(tiny_compose), *raw[sub_idx:]]
        res = subprocess.run(dry_cmd, check=False, capture_output=True, text=True)
        combined = res.stdout + res.stderr
        assert "unknown flag" not in combined.lower(), f"Invalid CLI flag in {dry_cmd}: {combined}"
        if subcmd in {"up", "down", "ps", "logs"}:
            assert res.returncode == 0, f"Unexpected dry-run failure for {dry_cmd}: {combined}"
        elif subcmd == "run":
            assert res.returncode == 0 or "interactive run is not supported in dry-run mode" in combined
        elif subcmd == "exec":
            assert res.returncode == 0 or 'service "postgres" is not running' in combined

    # Validate the real compose.soak.yaml + selftest override via docker compose config.
    target_service = _selftest_service_from_bootstrap()
    override_path = _generate_selftest_override_from_build_script(
        tmp_path / "compose.selftest.override.yaml"
    )
    cfg_env = {
        **os.environ,
        "AIRFLOW_IMAGE": "us-central1-docker.pkg.dev/example-project/dataforge-m5-m5token1/airflow@sha256:" + "a" * 64,
        "DATAFORGE_GCP_PROJECT_ID": "example-project",
        "DATAFORGE_SOAK_TOKEN": "m5token1",
        "DATAFORGE_SECRET_DIR": "/tmp/sec",
        "DATAFORGE_PG_DATA_DIR": "/tmp/pg",
        "DATAFORGE_AIRFLOW_LOGS_DIR": "/tmp/logs",
    }
    cfg_runtime = subprocess.run(
        [
            *compose_cmd,
            "-f",
            str(COMPOSE_SOAK_PATH),
            "--project-directory",
            str(COMPOSE_SOAK_PATH.parent),
            "config",
        ],
        check=False,
        env=cfg_env,
        capture_output=True,
        text=True,
    )
    assert cfg_runtime.returncode == 0, f"runtime compose config failed: {cfg_runtime.stdout}\n{cfg_runtime.stderr}"
    runtime_merged = yaml.safe_load(cfg_runtime.stdout)
    for svc_name, svc_cfg in runtime_merged["services"].items():
        assert "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE" not in (svc_cfg.get("environment") or {}), (
            f"runtime service {svc_name} unexpectedly leaked selftest flag"
        )

    cfg = subprocess.run(
        [
            *compose_cmd,
            "-f",
            str(COMPOSE_SOAK_PATH),
            "-f",
            str(override_path),
            "--project-directory",
            str(COMPOSE_SOAK_PATH.parent),
            "config",
        ],
        check=False,
        env=cfg_env,
        capture_output=True,
        text=True,
    )
    assert cfg.returncode == 0, f"compose config failed: {cfg.stdout}\n{cfg.stderr}"
    merged = yaml.safe_load(cfg.stdout)
    assert (
        merged["services"][target_service]["environment"]["DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE"]
        == "1"
    )
    for svc_name, svc_cfg in merged["services"].items():
        if svc_name == target_service:
            continue
        svc_env = svc_cfg.get("environment") or {}
        assert "DATAFORGE_SOAK_SELFTEST_DISABLE_DEADLINE" not in svc_env, (
            f"selftest config leaked deadline flag onto non-target service {svc_name}"
        )
