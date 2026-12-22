"""Point every integration test at the disposable test database and bucket."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from vn_stock_etl.config import PipelineSettings
from vn_stock_etl.testing import disposable_env, reset_warehouse


@pytest.fixture(scope="session", autouse=True)
def test_settings(tmp_path_factory: pytest.TempPathFactory) -> Iterator[PipelineSettings]:
    """Redirect the configured stack to its test targets for the whole session."""
    overrides = disposable_env(PipelineSettings())
    with pytest.MonkeyPatch.context() as patch:
        for name, value in overrides.items():
            patch.setenv(name, value)
        patch.setenv("DLT_DATA_DIR", str(tmp_path_factory.mktemp("dlt")))
        yield PipelineSettings()


@pytest.fixture
def warehouse(test_settings: PipelineSettings) -> Iterator[str]:
    """Yield the DSN of an empty test warehouse and wipe it again afterwards."""
    reset_warehouse(test_settings)
    yield test_settings.pg_dsn.get_secret_value()
    reset_warehouse(test_settings)
