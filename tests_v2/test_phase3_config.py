from __future__ import annotations

import json
from pathlib import Path

import pytest

from crossedge_v2.broker import BrokerConfig, QueueModel, load_broker_config
from crossedge_v2.engine_a import EngineAConfig, load_engine_a_config
from crossedge_v2.engine_b import EngineBConfig, load_engine_b_config
from crossedge_v2.evaluator import EvaluationConfig, load_evaluation_config
from crossedge_v2.features import FeatureConfig, load_feature_config


ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "config" / "v2"


def test_phase3_configs_load_strictly():
    features = load_feature_config(CONFIG / "features.json")
    assert isinstance(features, FeatureConfig)
    assert features.windows == (1, 5, 15, 30, 60)
    assert features.config_version

    broker = load_broker_config(CONFIG / "broker.json")
    assert isinstance(broker, BrokerConfig)
    assert broker.queue_model is QueueModel.CONSERVATIVE
    assert broker.latency_ms == 500.0

    engine_b = load_engine_b_config(CONFIG / "engine_b.json")
    assert isinstance(engine_b, EngineBConfig)
    assert engine_b.min_edge == 0.02

    engine_a = load_engine_a_config(CONFIG / "engine_a.json")
    assert isinstance(engine_a, EngineAConfig)
    assert engine_a.ladder_step in ("A0", "A1", "A2", "A3", "A4")

    evaluator = load_evaluation_config(CONFIG / "evaluator.json")
    assert isinstance(evaluator, EvaluationConfig)
    assert evaluator.min_fills == 400


def test_config_loaders_reject_unknown_keys_and_invalid_values(tmp_path):
    cases = [
        (load_feature_config, {"schema_version": 1, "unknown": True}, FeatureConfig),
        (load_broker_config, {"queue_model": "magic"}, BrokerConfig),
        (load_engine_b_config, {"tail_mode": "magic"}, EngineBConfig),
        (load_engine_a_config, {"ladder_step": "A9"}, EngineAConfig),
        (load_evaluation_config, {"confidence": 0.5}, EvaluationConfig),
    ]
    for index, (loader, payload, _cls) in enumerate(cases):
        path = tmp_path / f"bad-{index}.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        with pytest.raises(ValueError):
            loader(path)
