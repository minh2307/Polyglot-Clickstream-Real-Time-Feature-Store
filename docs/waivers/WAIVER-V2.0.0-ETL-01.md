# WAIVER-V2.0.0-ETL-01 — incremental ETL micro-fixture latency

**Status: APPROVED by the release owner on 2026-12-05.** Applicable release: **v2.0.0 only**. The approval was supplied explicitly in the release review conversation. This is an architectural acceptance exception, not a performance PASS.

## Scope and immutable evidence

Only the NFR-8.1 incremental ETL runtime comparison is waived for collection `040e7b9817`: the matched synthetic 6,000-row core fixture and 22,832 historical rows across four days, with three alternating V1/V2 pairs and 48/48 SHA-256 verified artifact references. Other performance, exact `DECIMAL(18,2)`, provenance, idempotency, loss, duplicate and fail-closed gates remain required. This approval does not extend to other fixtures, collections or releases.

| Metric | V1 median | V2 measured | Requirement | Disposition |
| --- | ---: | ---: | --- | --- |
| Incremental ETL runtime | 14,553.97 ms | 16,632.07 ms | At least 20% faster; ≤11,643.17 ms | WAIVED; strict FAIL, 14.28% slower |
| Small active data files | 20 | 9 | At least 30% fewer | PASS; 55.00% fewer |
| Active data bytes | 1,405,905 B | 830,112 B | At least 5% fewer | PASS; 40.96% fewer |
| Hot CDC p95 lag | 1,657 ms | 621 / 625 / 617 ms | <1,000 ms in each run | PASS; zero loss/duplicate side effects |
| Paired Redis rebuild MTTR | N/A | 6.05 / 6.08 / 5.69 s | SRS ≤60 s; also below the owner's 30 s target | PASS; zero parity drift |

The earlier standalone Chaos MTTR of 6.01 s is historical; the current paired median is 6.05 s. See the [release acceptance audit](../RELEASE-V2.0.0.md) and the unchanged [strict comparator report](../../benchmarks/baselines/comparison.md).

| Evidence file | SHA-256 |
| --- | --- |
| `benchmarks/baselines/v1.json` | `0bcbd035648f14b9e99399ef7f7d1da28d93e691f3befd4d70a559d9cda7afbe` |
| `benchmarks/baselines/v2.json` | `48def9ddaef8a3b285b6b5d507a91d4a6300f622b2b0a291e6a3e02f45689170` |
| `benchmarks/baselines/comparison.md` | `a07269cfe97983ba0e9153e867e8683238ba0148712b64db88aff21f6efb526c` |

Raw artifacts remain under ignored `benchmarks/raw/040e7b9817/`. Strict comparison still returns 0 for Phase 7, 1 for cumulative Phases 8–10 because of ETL runtime, and 2 for the locally resource-deferred Phase 11 benchmark. No comparator rule, SRS threshold, baseline measurement or artifact digest is changed by this waiver.

## Architectural rationale and limits of the evidence

The owner accepts the measured approximately 2.08 s ETL regression on this small fixture in exchange for ACID lakehouse publication, retained snapshots, Bronze SHA-256 provenance, versioned contracts, exact money reconciliation and idempotent replay. The measured file and active-byte gains support that decision. Active data bytes do not include retained snapshots and metadata; the comparator separately reports total lake usage.

Fixed container/JVM startup, catalog initialization and partition rewrites are plausible contributors. The supplied claims that transformations take under 1.5 s and that startup accounts for over 85% are not isolated by the current end-to-end benchmark. They are hypotheses, not verified profiling results. Likewise, amortization at 100,000–10,000,000 rows has not been benchmarked. Online request latency is measured separately through Hot CDC and Redis; this waiver does not cover an online latency regression.

## v2.1.0 follow-up

- Separate container/JVM/catalog startup from Silver, Gold and reconciliation timings, then repeat matched measurements at larger volumes.
- Evaluate `-XX:+TieredCompilation -XX:TieredStopAtLevel=1` for short-lived Spark containers, including correctness and throughput checks.
- Profile and extend the existing direct append path for unique source event IDs with no target collisions. That fast path already exists; conflict handling and reconciliation remain mandatory.

The waiver does not replace functional CI. The reviewed final commit still needs a successful CI run before publication; current successful remote runs precede the uncommitted runtime changes. Optional Phase 11 performance remains DEFERRED locally under NFR-11.1 when available RAM is below 8 GiB.
