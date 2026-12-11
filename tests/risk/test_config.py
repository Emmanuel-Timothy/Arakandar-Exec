from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from fluyt.config import load_config
from fluyt.models import TradingMode

EXAMPLE = Path(__file__).resolve().parents[2] / "config" / "fluyt.example.yaml"


def write(tmp_path: Path, **over) -> Path:
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw.update(over)
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump(raw))
    return p


def test_example_loads_as_paper():
    c = load_config(EXAMPLE, env={})
    assert c.mode is TradingMode.PAPER and not c.is_live


def test_paper_is_default(tmp_path):
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw.pop("mode"); raw.pop("live_confirmed")
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump(raw))
    assert load_config(p, env={}).mode is TradingMode.PAPER


def test_live_requires_confirmation(tmp_path):
    with pytest.raises(ValidationError):
        load_config(write(tmp_path, mode="live"), env={})
    c = load_config(write(tmp_path, mode="live", live_confirmed=True), env={})
    assert c.is_live


def test_env_can_force_paper_but_not_live(tmp_path):
    p = write(tmp_path, mode="live", live_confirmed=True)
    assert load_config(p, env={"FLUYT_MODE": "paper"}).mode is TradingMode.PAPER
    with pytest.raises(ValueError):
        load_config(EXAMPLE, env={"FLUYT_MODE": "live"})


def test_unknown_keys_rejected(tmp_path):
    with pytest.raises(ValidationError):
        load_config(write(tmp_path, max_daily_los=5), env={})


def test_missing_class_limit_rejected(tmp_path):
    raw = yaml.safe_load(EXAMPLE.read_text())
    del raw["risk"]["max_position_notional_per_class"]["crypto"]
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump(raw))
    with pytest.raises(ValidationError):
        load_config(p, env={})


@pytest.mark.parametrize("key,val", [("max_daily_loss", 0), ("max_total_exposure", -1), ("symbols", {})])
def test_bad_risk_values_rejected(tmp_path, key, val):
    raw = yaml.safe_load(EXAMPLE.read_text())
    raw["risk"][key] = val
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump(raw))
    with pytest.raises(ValidationError):
        load_config(p, env={})
