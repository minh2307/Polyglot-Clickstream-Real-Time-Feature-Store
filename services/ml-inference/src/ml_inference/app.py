"""Internal feature-backed scoring and search normalization API."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import math
import os
from pathlib import Path
from typing import Annotated
from urllib.parse import quote
from uuid import uuid4

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
import httpx
from pydantic import BaseModel, ConfigDict, StringConstraints
from redis.asyncio import Redis
from redis.exceptions import RedisError

from .model import FEATURES, Model
from .search import normalize_query

Identity = Annotated[str, StringConstraints(min_length=1, max_length=128, pattern=r"^[^/\s.][^/\s]*$")]


class ScoreRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    user_id: Identity
    product_id: Identity


def unavailable():
    trace_id = uuid4().hex
    return JSONResponse({"error": "DEPENDENCY_UNAVAILABLE", "trace_id": trace_id}, status_code=503,
                        headers={"X-Trace-Id": trace_id})


async def features(client, group, identity, cutoff, names):
    resp = await client.get(f"/api/v1/features/{group}/{quote(identity, safe='')}", params={"as_of": cutoff})
    resp.raise_for_status()
    body = resp.json()
    received = datetime.fromisoformat(body["as_of"].replace("Z", "+00:00"))
    if received != datetime.fromisoformat(cutoff.replace("Z", "+00:00")) or body[group[:-1] + "_id"] != identity:
        raise ValueError("Feature response does not match the requested identity and cutoff")
    values = [body["features"][key] for key in names]
    if any((type(v) is not int if name != FEATURES[-1] else type(v) not in (int, float))
           or not math.isfinite(v) or v < 0 for name, v in zip(names, values, strict=True)):
        raise ValueError("Invalid feature value")
    return values


def create_app(*, model_dir=None, feature_transport=None):
    @asynccontextmanager
    async def lifespan(app):
        app.state.model = Model(Path(model_dir or os.getenv("ML_MODEL_DIR", "/models")))
        headers = {}
        if key := os.getenv("APP_SECURITY_API_KEY"):
            headers["X-API-Key"] = key
        timeout = float(os.getenv("ML_FEATURE_TIMEOUT_SECONDS", ".10"))
        async with (
            httpx.AsyncClient(base_url=os.getenv("API_BASE_URL", "http://ingestion-serving-api:8080"),
                              headers=headers, timeout=timeout, transport=feature_transport,
                              limits=httpx.Limits(max_connections=64, max_keepalive_connections=32)) as client,
            Redis.from_url(os.getenv("SEARCH_REDIS_URL", "redis://redis:6379/0"), decode_responses=True,
                           socket_timeout=.10, socket_connect_timeout=.10) as redis,
        ):
            app.state.http = client
            app.state.redis = redis
            app.state.timeout = timeout
            yield

    app = FastAPI(lifespan=lifespan)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/api/v2/ml/cart-abandonment/score")
    async def score(body: ScoreRequest, request: Request):
        state = request.app.state
        cutoff = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        reads = (
            asyncio.create_task(features(state.http, "users", body.user_id, cutoff, FEATURES[:3])),
            asyncio.create_task(features(state.http, "products", body.product_id, cutoff, FEATURES[3:])),
        )
        try:
            async with asyncio.timeout(state.timeout):
                user, product = await asyncio.gather(*reads)
            return {"risk": state.model.predict(user + product), "model_version": state.model.version, "as_of": cutoff}
        except (TimeoutError, httpx.HTTPError, ValueError, TypeError, KeyError, AttributeError, OverflowError, RuntimeError):
            return unavailable()
        finally:
            for task in reads:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*reads, return_exceptions=True)

    @app.get("/api/v2/search/normalize")
    async def normalize(request: Request, q: Annotated[str, Query(min_length=1, max_length=200)]):
        try:
            return await normalize_query(request.app.state.redis, q)
        except (RedisError, ValueError):
            return unavailable()

    return app


app = create_app()
