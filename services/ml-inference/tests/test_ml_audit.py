"""Targeted adversarial tests for Phase 9 ML inference, training manifest, and search normalization."""

import asyncio
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json

import httpx
from fastapi.testclient import TestClient
import pytest

from ml_inference.app import create_app
from ml_inference.model import FEATURES, Model
from ml_inference.search import ACTIVE, _version_key, normalize_query
from ml_inference.train import train
from test_ml import bundle  # noqa: F401


def test_startup_rejects_corrupted_feature_order_and_invalid_threshold(bundle, tmp_path):
    root, _ = bundle
    (tmp_path / "model.onnx").write_bytes((root / "model.onnx").read_bytes())
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))

    bad_order = dict(manifest, feature_order=list(reversed(FEATURES)))
    (tmp_path / "manifest.json").write_text(json.dumps(bad_order), encoding="utf-8")
    with pytest.raises(ValueError, match="feature order"), TestClient(create_app(model_dir=tmp_path)):
        pass

    bad_threshold = dict(manifest, threshold=1.5)
    (tmp_path / "manifest.json").write_text(json.dumps(bad_threshold), encoding="utf-8")
    with pytest.raises(ValueError, match="threshold"), TestClient(create_app(model_dir=tmp_path)):
        pass


@pytest.mark.parametrize("mode", ["wrong_as_of", "negative_feature", "bool_feature"])
def test_score_rejects_mismatched_cutoff_or_invalid_features_with_503(bundle, mode):
    root, _ = bundle

    async def upstream(req):
        is_user = req.url.path.endswith("/u")
        fields = FEATURES[:3] if is_user else FEATURES[3:]
        feats = dict.fromkeys(fields, 1)
        as_of = req.url.params["as_of"]
        if mode == "wrong_as_of" and is_user:
            as_of = "2020-01-01T00:00:00.000Z"
        elif mode == "negative_feature" and is_user:
            feats[FEATURES[0]] = -1
        elif mode == "bool_feature" and not is_user:
            feats[FEATURES[3]] = True
        return httpx.Response(
            200,
            json={
                "as_of": as_of,
                ("user_id" if is_user else "product_id"): ("u" if is_user else "p"),
                "features": feats,
            },
        )

    with TestClient(create_app(model_dir=root, feature_transport=httpx.MockTransport(upstream))) as client:
        resp = client.post("/api/v2/ml/cart-abandonment/score", json={"user_id": "u", "product_id": "p"})
    assert resp.status_code == 503
    assert resp.headers["X-Trace-Id"] == resp.json()["trace_id"]
    assert "risk" not in resp.json()


def test_search_single_hop_only_and_unicode_nfkc_normalization():
    class FakeRedis:
        def __init__(self, store):
            self.store = store

        async def get(self, key):
            return self.store.get(key)

    redis = FakeRedis(
        {
            ACTIVE: "v1",
            _version_key("v1"): json.dumps({"ear phones": "headphones", "headphones": "audio", "a": "b", "b": "a"}),
        }
    )
    # Single-hop only: "ear phones" -> "headphones", MUST NOT chain to "audio".
    res = asyncio.run(normalize_query(redis, "  ＥＡＲ\u3000phones  "))
    assert res == {"normalized_query": "headphones", "mapping_version": "v1"}
    # Cyclic mapping terminates in 1 hop.
    assert asyncio.run(normalize_query(redis, " A ")) == {"normalized_query": "b", "mapping_version": "v1"}


def test_train_rejects_tampered_pit_manifest(tmp_path):
    dataset = tmp_path / "pit.jsonl"
    as_of = datetime(2026, 1, 1, tzinfo=timezone.utc)
    dataset.write_text(
        json.dumps(
            {
                "anchor_event_id": "1",
                "anchor_event_type": "add_to_cart",
                "as_of": as_of.isoformat(),
                "product_id": "p",
                "label_available_at": (as_of + timedelta(minutes=5)).isoformat(),
                "label": 1,
                **dict(zip(FEATURES, [0, 0, 0, 0, 0, 0])),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    dataset.with_name(dataset.name + ".manifest.json").write_text(
        json.dumps(
            {
                "feature_order": FEATURES,
                "snapshot_id": 1,
                "dataset_sha256": "0" * 64,
                "labels_as_of": (as_of + timedelta(days=2)).isoformat(),
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="verified PIT data"):
        train(dataset, tmp_path / "model", "v1")
