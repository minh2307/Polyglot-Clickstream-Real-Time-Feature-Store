from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
import os
from pathlib import Path

import httpx
from fastapi.testclient import TestClient
import pytest

from ml_inference.app import create_app
from ml_inference.model import FEATURES, Model
from ml_inference.train import train


@pytest.fixture(scope="module")
def bundle(tmp_path_factory):
    root = tmp_path_factory.mktemp("ml")
    dataset = root / "pit.jsonl"
    as_of = datetime(2026, 1, 1, tzinfo=timezone.utc)
    rows = []
    for i in range(40):
        rows.append({
            "anchor_event_id": str(i), "anchor_event_type": "add_to_cart" if i % 3 else "checkout_started",
            "as_of": (as_of + timedelta(hours=i)).isoformat(), "product_id": "p",
            "label_available_at": (as_of + timedelta(hours=i, minutes=10)).isoformat(), "label": i % 2,
            **dict(zip(FEATURES, [i % 5, i % 2, i % 6, 2, i % 3, i % 3 / 2])),
        })
    rows[0]["label"] = rows[0]["label_available_at"] = None  # right censored
    rows[1]["label_available_at"] = (as_of + timedelta(hours=35)).isoformat()  # past split
    dataset.write_text("".join(json.dumps(row) + "\n" for row in rows))
    dataset.with_name(dataset.name + ".manifest.json").write_text(json.dumps({
        "feature_order": FEATURES, "snapshot_id": 1,
        "dataset_sha256": sha256(dataset.read_bytes()).hexdigest(),
        "labels_as_of": (as_of + timedelta(days=5)).isoformat(),
    }))
    return root / "model", train(dataset, root / "model", "test-v1")


def test_temporal_training_and_onnx_parity(bundle):
    root, info = bundle
    assert info["train_rows"] == 30
    assert info["evaluation_rows"] == 8
    assert info["max_probability_delta"] <= 0.0001
    assert 0 <= Model(root).predict([1, 1, 1, 1, 1, 1]) <= 1


def test_startup_rejects_model_digest(bundle, tmp_path):
    root, _ = bundle
    (tmp_path / "model.onnx").write_bytes((root / "model.onnx").read_bytes() + b"x")
    (tmp_path / "manifest.json").write_bytes((root / "manifest.json").read_bytes())
    with pytest.raises(ValueError, match="SHA-256"), TestClient(create_app(model_dir=tmp_path)):
        pass


def test_score_has_shared_cutoff_concurrent_calls_and_api_key(bundle, monkeypatch):
    import asyncio

    root, _ = bundle
    visits = []
    started = asyncio.Event()
    monkeypatch.setenv("APP_SECURITY_API_KEY", "fixture-key")

    async def simultaneous(req):
        visits.append(req)
        if len(visits) == 2:
            started.set()
        await asyncio.wait_for(started.wait(), timeout=.05)
        is_user = req.url.path.endswith("/u")
        fields = FEATURES[:3] if is_user else FEATURES[3:]
        return httpx.Response(200, json={"as_of": req.url.params["as_of"],
                                        ("user_id" if is_user else "product_id"): ("u" if is_user else "p"),
                                        "features": dict.fromkeys(fields, 1)})

    with TestClient(create_app(model_dir=root, feature_transport=httpx.MockTransport(simultaneous))) as client:
        response = client.post("/api/v2/ml/cart-abandonment/score", json={"user_id": "u", "product_id": "p"})
    assert response.status_code == 200
    assert len(visits) == 2
    assert {visit.headers["X-API-Key"] for visit in visits} == {"fixture-key"}
    payload = response.json()
    assert payload["model_version"] == "test-v1"
    assert {request.url.params["as_of"] for request in visits} == {payload["as_of"]}
    assert 0 <= payload["risk"] <= 1


@pytest.mark.parametrize("failure", ["timeout", "http"])
def test_dependency_failure_returns_trace_id(bundle, monkeypatch, failure):
    import asyncio

    root, _ = bundle
    monkeypatch.setenv("ML_FEATURE_TIMEOUT_SECONDS", ".03")

    async def failing(req):
        if failure == "timeout":
            await asyncio.sleep(.3)
        return httpx.Response(502)

    with TestClient(create_app(model_dir=root, feature_transport=httpx.MockTransport(failing))) as client:
        response = client.post("/api/v2/ml/cart-abandonment/score", json={"user_id": "u", "product_id": "p"})
    assert response.status_code == 503
    assert response.headers["X-Trace-Id"] == response.json()["trace_id"]
    assert "risk" not in response.json()


def test_redis_publication_rollback_and_telemetry(bundle):
    from ml_inference.search import _version_key, ACTIVE, approved_mappings, observe_search, publish
    from redis.asyncio import Redis

    root, _ = bundle
    url = os.getenv("SEARCH_REDIS_URL", "redis://redis:6379/0")
    summary = {"top_zero_result_keywords": [{"keyword": "ear phones", "zero_results": 3},
                                             {"keyword": "headphones", "zero_results": 1}]}
    v1 = approved_mappings(summary, {"mappings": {"ear phones": "headphones", "headphones": "audio"}})
    with pytest.raises(ValueError):
        approved_mappings(summary, {"mappings": {"unapproved": "headphones"}})
    with TestClient(create_app(model_dir=root)) as client:
        async def scenario():
            async with Redis.from_url(url, decode_responses=True) as redis:
                await redis.delete(ACTIVE, _version_key("p9-1"), _version_key("p9-2"))
                try:
                    await publish(redis, "p9-1", v1)
                    q = "  ＥＡＲ　 phones  "
                    assert client.get("/api/v2/search/normalize", params={"q": q}).json() == {
                        "normalized_query": "headphones", "mapping_version": "p9-1"}
                    telemetry = []

                    async def route(raw):
                        return client.get("/api/v2/search/normalize", params={"q": raw}).json()

                    async def catalog(query):
                        return ["prod-1"] if query == "headphones" else []

                    async def emit(event):
                        telemetry.append(event)

                    assert await observe_search(q, route, catalog, emit) == ["prod-1"]
                    assert telemetry == [{"keyword": q, "result_count": 1}]
                    await publish(redis, "p9-2", {})
                    assert client.get("/api/v2/search/normalize", params={"q": q}).json()["normalized_query"] == "ear phones"
                    await publish(redis, "p9-1")
                    assert client.get("/api/v2/search/normalize", params={"q": q}).json()["mapping_version"] == "p9-1"
                    with pytest.raises(ValueError):
                        await publish(redis, "p9-1", {})
                finally:
                    await redis.delete(ACTIVE, _version_key("p9-1"), _version_key("p9-2"))

        import asyncio
        asyncio.run(scenario())
