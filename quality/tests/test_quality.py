"""Unit tests for Soda Core configuration, SodaCL checks, and quality runner."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import yaml
from soda.scan import Scan

from quality.run import (
    CHECKS_DIR,
    DEFAULT_CONFIG_PATH,
    DEFAULT_SUITES,
    REQUIRED_ENV_VARS,
    main,
    render_configuration,
    run_checks,
    validate_env,
)

SAMPLE_ENV: dict[str, str] = {
    "POSTGRES_HOST": "localhost",
    "POSTGRES_PORT": "5432",
    "POSTGRES_DB": "econ",
    "POSTGRES_USER": "econ_user",
    "POSTGRES_PASSWORD": "test_password",
}


def _make_mock_scan(
    *,
    exit_code: int = 0,
    has_fails: bool = False,
    has_errors: bool = False,
    error_text: str | None = None,
    checks: list[dict[str, Any]] | None = None,
) -> MagicMock:
    scan = MagicMock()
    scan.execute.return_value = exit_code
    scan.has_check_fails.return_value = has_fails
    scan.has_error_logs.return_value = has_errors
    scan.get_error_logs_text.return_value = error_text
    scan.get_scan_results.return_value = {
        "checks": checks
        if checks is not None
        else [{"name": "row_count > 0", "table": "fx_rates", "outcome": "pass"}]
    }
    return scan


class TestConfigurationAndYaml:
    """Tests for configuration.yml rendering and SodaCL YAML validity."""

    def test_configuration_renders_with_env_vars(self) -> None:
        rendered = render_configuration(DEFAULT_CONFIG_PATH, env=SAMPLE_ENV)
        parsed = yaml.safe_load(rendered)

        assert "data_source thai_econ_raw" in parsed
        assert "data_source thai_econ_marts" in parsed

        raw_ds = parsed["data_source thai_econ_raw"]
        assert raw_ds["type"] == "postgres"
        assert raw_ds["host"] == "localhost"
        assert str(raw_ds["port"]) == "5432"
        assert raw_ds["database"] == "econ"
        assert raw_ds["username"] == "econ_user"
        assert raw_ds["password"] == "test_password"
        assert raw_ds["schema"] == "raw"

        marts_ds = parsed["data_source thai_econ_marts"]
        assert marts_ds["type"] == "postgres"
        assert marts_ds["schema"] == "marts"

    def test_configuration_raises_on_missing_env_var(self) -> None:
        incomplete_env = {k: v for k, v in SAMPLE_ENV.items() if k != "POSTGRES_PASSWORD"}
        with pytest.raises(KeyError, match="POSTGRES_PASSWORD"):
            render_configuration(DEFAULT_CONFIG_PATH, env=incomplete_env)

    @pytest.mark.parametrize(
        "yaml_path",
        [
            DEFAULT_CONFIG_PATH,
            CHECKS_DIR / "raw_fx_checks.yml",
            CHECKS_DIR / "marts_fx_checks.yml",
        ],
    )
    def test_yaml_files_are_valid(self, yaml_path: Path) -> None:
        assert yaml_path.is_file()
        loaded = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
        assert isinstance(loaded, dict)
        assert len(loaded) > 0

    def test_sodacl_raw_checks_parse_without_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for k, v in SAMPLE_ENV.items():
            monkeypatch.setenv(k, v)

        scan = Scan()
        scan.set_data_source_name("thai_econ_raw")
        scan.add_configuration_yaml_file(str(DEFAULT_CONFIG_PATH))
        scan.add_sodacl_yaml_file(str(CHECKS_DIR / "raw_fx_checks.yml"))

        assert not scan.has_error_logs(), scan.get_error_logs_text()
        table_cfg = scan._sodacl_cfg.data_source_scan_cfgs["thai_econ_raw"].tables_cfgs["fx_rates"]
        partition_cfg = table_cfg.partition_cfgs[0]
        table_checks = [c.name for c in partition_cfg.check_cfgs]
        col_checks = [
            c.name
            for cc in partition_cfg.column_checks_cfgs.values()
            for c in cc.check_cfgs
        ]
        all_check_names = table_checks + col_checks
        assert len(all_check_names) == 5
        assert any("not empty" in name for name in all_check_names)
        assert any("duplicate" in name.lower() for name in all_check_names)
        assert any("range" in name.lower() for name in all_check_names)
        assert any("ingested" in name.lower() for name in all_check_names)
        assert any("missing weekdays" in name.lower() for name in all_check_names)

    def test_sodacl_marts_checks_parse_without_errors(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for k, v in SAMPLE_ENV.items():
            monkeypatch.setenv(k, v)

        scan = Scan()
        scan.set_data_source_name("thai_econ_marts")
        scan.add_configuration_yaml_file(str(DEFAULT_CONFIG_PATH))
        scan.add_sodacl_yaml_file(str(CHECKS_DIR / "marts_fx_checks.yml"))

        assert not scan.has_error_logs(), scan.get_error_logs_text()
        table_cfg = scan._sodacl_cfg.data_source_scan_cfgs["thai_econ_marts"].tables_cfgs[
            "fct_fx_monthly"
        ]
        partition_cfg = table_cfg.partition_cfgs[0]
        table_checks = [c.name for c in partition_cfg.check_cfgs]
        col_checks = [
            c.name
            for cc in partition_cfg.column_checks_cfgs.values()
            for c in cc.check_cfgs
        ]
        all_check_names = table_checks + col_checks
        assert len(all_check_names) == 3
        assert any("not empty" in name for name in all_check_names)
        assert any("duplicate" in name.lower() for name in all_check_names)
        assert any("range" in name.lower() for name in all_check_names)


class TestRunnerAndCli:
    """Tests for run_checks() and CLI exit codes using mocked Soda Scan."""

    def test_validate_env_detects_missing_vars(self) -> None:
        assert validate_env(SAMPLE_ENV) == []
        assert validate_env({}) == list(REQUIRED_ENV_VARS)

    def test_run_checks_returns_true_when_all_pass(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        for k, v in SAMPLE_ENV.items():
            monkeypatch.setenv(k, v)

        scans: list[MagicMock] = []

        def factory() -> MagicMock:
            mock_scan = _make_mock_scan(exit_code=0, has_fails=False, has_errors=False)
            scans.append(mock_scan)
            return mock_scan

        passed = run_checks(scan_factory=factory, load_env_file=False)
        assert passed is True
        assert len(scans) == len(DEFAULT_SUITES)
        scans[0].set_data_source_name.assert_called_once_with("thai_econ_raw")
        scans[1].set_data_source_name.assert_called_once_with("thai_econ_marts")

        output = capsys.readouterr().out
        assert "PASSED" in output
        assert "[PASS]" in output

    def test_run_checks_returns_false_on_check_failure(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        for k, v in SAMPLE_ENV.items():
            monkeypatch.setenv(k, v)

        def factory() -> MagicMock:
            return _make_mock_scan(
                exit_code=2,
                has_fails=True,
                has_errors=False,
                checks=[{"name": "row_count > 0", "table": "fx_rates", "outcome": "fail"}],
            )

        passed = run_checks(scan_factory=factory, load_env_file=False)
        assert passed is False
        output = capsys.readouterr().out
        assert "FAILED" in output
        assert "[FAIL]" in output

    def test_run_checks_returns_false_on_scan_error(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        for k, v in SAMPLE_ENV.items():
            monkeypatch.setenv(k, v)

        def factory() -> MagicMock:
            return _make_mock_scan(
                exit_code=3,
                has_fails=False,
                has_errors=True,
                error_text="Could not connect to PostgreSQL",
                checks=[],
            )

        passed = run_checks(scan_factory=factory, load_env_file=False)
        assert passed is False
        output = capsys.readouterr().out
        assert "Could not connect to PostgreSQL" in output
        assert "FAILED" in output

    def test_run_checks_fails_fast_when_env_missing(
        self, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        for var in REQUIRED_ENV_VARS:
            monkeypatch.delenv(var, raising=False)

        factory = MagicMock()
        passed = run_checks(scan_factory=factory, load_env_file=False)
        assert passed is False
        factory.assert_not_called()
        err = capsys.readouterr().err
        assert "Missing required environment variables" in err

    def test_cli_main_returns_zero_on_pass(self) -> None:
        with patch("quality.run.run_checks", return_value=True) as mock_run:
            assert main([]) == 0
            mock_run.assert_called_once()
            _, kwargs = mock_run.call_args
            assert len(kwargs["suites"]) == 2

    def test_cli_main_returns_nonzero_on_fail(self) -> None:
        with patch("quality.run.run_checks", return_value=False):
            assert main([]) == 1

    def test_cli_suite_filter_selects_single_suite(self) -> None:
        with patch("quality.run.run_checks", return_value=True) as mock_run:
            assert main(["--suite", "raw"]) == 0
            _, kwargs = mock_run.call_args
            assert [s.name for s in kwargs["suites"]] == ["raw"]

        with patch("quality.run.run_checks", return_value=True) as mock_run:
            assert main(["--suite", "marts"]) == 0
            _, kwargs = mock_run.call_args
            assert [s.name for s in kwargs["suites"]] == ["marts"]


@pytest.mark.integration
def test_live_postgres_quality_checks() -> None:
    """Integration test: run Soda Core checks against a populated live Postgres instance."""
    assert run_checks() is True
