"""Approved one-way search mappings, versioned in Redis."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import re
import unicodedata

from redis.asyncio import Redis

PREFIX = "{search-recovery}:"
ACTIVE = PREFIX + "active"
VALID_VERSION = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}")
SWAP = """
local current = redis.call('GET', KEYS[2])
if ARGV[2] == 'publish' then
    if current and current ~= ARGV[3] then return -1 end
    if not current then redis.call('SET', KEYS[2], ARGV[3]) end
elseif not current then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1])
return 1
"""


def normalize_text(query):
    return " ".join(unicodedata.normalize("NFKC", query).lower().split())


def _version_key(version):
    if not isinstance(version, str) or not VALID_VERSION.fullmatch(version) or version == "unmapped":
        raise ValueError("Invalid search mapping version")
    return PREFIX + "version:" + version


def approved_mappings(summary, approved):
    candidates = summary.get("olap_summary", summary).get("search_no_result_rate", summary)
    candidates = {normalize_text(row["keyword"]) for row in candidates["top_zero_result_keywords"]
                  if row["zero_results"] > 0}
    mappings = {}
    for raw, destination in approved["mappings"].items():
        source, target = normalize_text(raw), normalize_text(destination)
        if not target or not source or source == target or source not in candidates:
            raise ValueError("Mappings must map observed zero-result candidates to a distinct query")
        if source in mappings and target != mappings[source]:
            raise ValueError("Conflicting normalized source")
        mappings[source] = target
    return mappings


async def publish(redis, version, mappings=None):
    key = _version_key(version)
    operation = "publish" if mappings is not None else "rollback"
    serialized = json.dumps(mappings, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    status = await redis.eval(SWAP, 2, ACTIVE, key, version, operation, serialized)
    if status != 1:
        raise ValueError("Mapping version is missing or already contains different bytes")


async def normalize_query(redis, raw_query):
    text = normalize_text(raw_query)
    version = await redis.get(ACTIVE)
    if version is None:
        return {"normalized_query": text, "mapping_version": "unmapped"}
    blob = await redis.get(_version_key(version))
    if blob is None:
        raise ValueError("Active search mapping is missing")
    return {"normalized_query": json.loads(blob).get(text, text), "mapping_version": version}


async def observe_search(raw_query, normalize, backend, emit):
    """Run the adapter's real lookup and keep the original keyword in telemetry."""
    effective = await normalize(raw_query)
    results = await backend(effective["normalized_query"])
    await emit({"keyword": raw_query, "result_count": len(results)})
    return results


async def _main(args):
    async with Redis.from_url(os.getenv("SEARCH_REDIS_URL", "redis://redis:6379/0"), decode_responses=True,
                              socket_timeout=.5, socket_connect_timeout=.5) as redis:
        if args.command == "publish":
            approvals = json.loads(args.approved.read_text(encoding="utf-8"))
            summary = json.loads(args.candidates.read_text(encoding="utf-8"))
            await publish(redis, approvals["mapping_version"], approved_mappings(summary, approvals))
        else:
            await publish(redis, args.version)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    publication = sub.add_parser("publish")
    publication.add_argument("--candidates", type=Path, required=True)
    publication.add_argument("--approved", type=Path, required=True)
    sub.add_parser("rollback").add_argument("version")
    asyncio.run(_main(parser.parse_args()))


if __name__ == "__main__":
    main()
