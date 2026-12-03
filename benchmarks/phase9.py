"""Matched search evidence and end-to-end scoring measurements."""

import argparse
import http.client
import json
import math
from pathlib import Path
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen


def lookup(catalog, query):
    text = query.lower().strip()
    return [item["id"] for item in catalog if text in item["terms"]]


def search_evidence(fixture, normalizer=None):
    reports = {}
    for name in ("historical", "held_out"):
        raw_queries = fixture[name]
        if name == "held_out" and set(raw_queries) & set(fixture["development"]):
            raise ValueError("Held-out search queries overlap mapping development")
        events = []
        for raw in raw_queries:
            query = normalizer(raw) if normalizer else raw
            results = lookup(fixture["catalog"], query)
            events.append({"keyword": raw, "result_count": len(results), "effective_query": query, "result_ids": results})
        reports[name] = {"total_searches": len(events),
                         "zero_result_searches": sum(event["result_count"] == 0 for event in events),
                         "events": events}
    return reports


def development_candidates(fixture):
    return {"top_zero_result_keywords": [{"keyword": query, "zero_results": 1}
                                         for query in fixture["development"]
                                         if not lookup(fixture["catalog"], query)]}


def service_normalizer(base_url):
    def normalize(query):
        with urlopen(f"{base_url}/api/v2/search/normalize?{urlencode({'q': query})}", timeout=2) as response:
            return json.load(response)["normalized_query"]

    return normalize


def score_measurement(base_url, users, products, samples=200):
    origin = urlsplit(base_url)
    conn = http.client.HTTPConnection(origin.hostname, origin.port, timeout=2)
    results = []
    try:
        for i in range(-15, samples):
            pair = {"user_id": users[i % len(users)], "product_id": products[i % len(products)]}
            start = time.monotonic_ns()
            try:
                conn.request("POST", "/api/v2/ml/cart-abandonment/score",
                             json.dumps(pair), {"Content-Type": "application/json"})
                response = conn.getresponse()
                raw = response.read()
                reply = json.loads(raw)
                valid = (response.status == 200 and set(reply) == {"risk", "model_version", "as_of"}
                         and type(reply["risk"]) in (int, float) and 0 <= reply["risk"] <= 1
                         and bool(reply["model_version"]) and bool(reply["as_of"]))
                entry = {"status": response.status, "valid": valid, "reply": reply, **pair}
            except (OSError, ValueError, http.client.HTTPException) as err:
                conn.close()
                entry = {"status": 0, "valid": False, "error": type(err).__name__, **pair}
            entry["elapsed_ms"] = (time.monotonic_ns() - start) / 1_000_000
            if i >= 0:
                results.append(entry)
    finally:
        conn.close()
    ordered = sorted(row["elapsed_ms"] for row in results)
    latency = {f"p{percentile}_ms": ordered[math.ceil(samples * percentile / 100) - 1] for percentile in (50, 95, 99)}
    return {"score_latency": {"samples": samples, **latency},
            "score_error_rate": sum(not row["valid"] for row in results) / samples, "requests": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--users", nargs="+", required=True)
    parser.add_argument("--products", nargs="+", required=True)
    parser.add_argument("--search-fixture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    fixture = json.loads(args.search_fixture.read_text())
    args.output.write_text(json.dumps({
        "v1_search": search_evidence(fixture),
        "v2_search": search_evidence(fixture, service_normalizer(args.url)),
        **score_measurement(args.url, args.users, args.products),
    }))


if __name__ == "__main__":
    main()
