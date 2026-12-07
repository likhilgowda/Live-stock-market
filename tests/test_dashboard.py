"""Unit tests for dashboard data loading helpers in src/dashboard/app.py."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from src.dashboard.app import _get_setting, load_local_parquet


def test_get_setting_uses_default_when_env_is_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOCAL_PROCESSED_DIR", "")
    assert _get_setting("LOCAL_PROCESSED_DIR", "data/processed") == "data/processed"

    monkeypatch.setenv("LOCAL_PROCESSED_DIR", "custom/parquet")
    assert _get_setting("LOCAL_PROCESSED_DIR", "data/processed") == "custom/parquet"


def test_load_local_parquet_ignores_empty_dir_and_non_parquet_files(tmp_path: Path) -> None:
    # Empty path string must NOT scan '.' (current working directory)
    assert load_local_parquet("").empty
    assert load_local_parquet(str(tmp_path / "missing_dir")).empty

    # Non-parquet junk file in directory must be ignored cleanly
    (tmp_path / "0.26.0").write_text('{"jsonrpc":"2.0"}', encoding="utf-8")
    assert load_local_parquet(str(tmp_path)).empty

    # Valid Hive-partitioned parquet file loads cleanly
    part_dir = tmp_path / "symbol=AAPL" / "date=2026-12-04"
    part_dir.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "timestamp": "2026-12-04T15:00:00Z",
                "open": 345.0,
                "high": 347.0,
                "low": 344.0,
                "close": 346.5,
                "volume": 10000,
                "previous_close": 345.0,
            }
        ]
    ).to_parquet(part_dir / "part_001.parquet", index=False)

    loaded = load_local_parquet(str(tmp_path))
    assert len(loaded) == 1
    assert loaded.iloc[0]["symbol"] == "AAPL"
    assert loaded.iloc[0]["date"] == "2026-12-04"
    assert loaded.iloc[0]["close"] == pytest.approx(346.5)
