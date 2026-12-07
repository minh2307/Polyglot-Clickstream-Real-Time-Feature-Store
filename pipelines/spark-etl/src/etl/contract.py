"""Versioned validation shared by the Bronze writer and lake DLQ replay."""

from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, DecimalException
import json
from pathlib import Path
import re


CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
DEFAULT_VERSION = "1.0"
ISO_ZONED = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})"
MONEY = r"[+-]?[0-9]+(?:\.[0-9]+)?"
REPLAY_MONEY = (
    (r"[0-9]+,[0-9]{1,2}", "", ","),
    (r"[0-9]{1,3}(?:,[0-9]{3})+\.[0-9]{1,2}", ",", "."),
    (r"[0-9]{1,3}(?:\.[0-9]{3})+,[0-9]{1,2}", ".", ","),
)


def _unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON member")
    return result


def parse_record(raw: bytes) -> dict | None:
    try:
        doc = json.loads(raw.decode("utf-8"), parse_float=Decimal, parse_constant=Decimal,
                         object_pairs_hook=_unique_object)
        # JSON permits neither non-finite tokens nor unpaired Unicode surrogates.
        json.dumps(doc, ensure_ascii=False, allow_nan=False, default=_finite_decimal).encode("utf-8")
        return doc if isinstance(doc, dict) else None
    except (ValueError, DecimalException, RecursionError):
        return None


def _finite_decimal(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("Non-finite JSON number")
    return str(value)


def _text(value: object, max_length: int = 128) -> bool:
    return isinstance(value, str) and bool(value.strip()) and len(value) <= max_length


def _timestamp(value, repair: bool) -> tuple[datetime, str, str]:
    if not isinstance(value, str):
        raise ValueError("Timestamp requires a timezone")
    if repair:
        value = value.strip().replace(" ", "T", 1)
        value = re.sub(r"([+-][0-9]{2})([0-9]{2})$", r"\1:\2", value)
    if not re.fullmatch(ISO_ZONED, value):
        raise ValueError("Timestamp requires an ISO offset")
    if not value.endswith("Z") and (int(value[-5:-3]) > 23 or int(value[-2:]) > 59):
        raise ValueError("Invalid UTC offset")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)
    fraction = re.search(r"\.([0-9]+)", value)
    nanos = (fraction[1] if fraction else "").ljust(9, "0")
    normalized = dt.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return dt, normalized, nanos


@dataclass(frozen=True)
class Validation:
    document: dict | None = None
    reason: str | None = None
    legacy: tuple[str, ...] = ()


@dataclass(frozen=True)
class Contract:
    rules: dict

    @classmethod
    def load(cls, version: str) -> "Contract":
        if not re.fullmatch(r"[0-9]+\.[0-9]+", version):
            raise ValueError("Invalid contract version")
        rules = json.loads((CONTRACTS / f"{version}.json").read_text(encoding="utf-8"))
        if rules["version"] != version:
            raise ValueError("Contract version does not match its file")
        return cls(rules)

    @property
    def version(self):
        return self.rules["version"]

    @property
    def null_fields(self):
        return {name: field["max_bronze_null_rate"] for name, field in self.rules["fields"].items()
                if "max_bronze_null_rate" in field}

    def failed_null_fields(self, missing: dict[str, int], total: int) -> list[str]:
        return [key for key, limit in self.null_fields.items()
                if total and missing.get(key, 0) > Decimal(str(limit)) * total]

    def _money(self, value, repair):
        if isinstance(value, str):
            if repair and not re.fullmatch(MONEY, value):
                for pattern, grouping, point in REPLAY_MONEY:
                    if re.fullmatch(pattern, value):
                        value = value.replace(grouping, "").replace(point, ".")
                        break
            scientific_repair = (repair and self.rules['repair'].get('decimal_exponents', False)
                                 and re.fullmatch(r'[+-]?[0-9]+(?:\.[0-9]+)?[eE][+-]?[0-9]+', value))
            if not re.fullmatch(MONEY, value) and not scientific_repair:
                raise ValueError("Invalid monetary syntax")
            value = Decimal(value)
        if type(value) is int:
            value = Decimal(value)
        spec = self.rules["money"]
        if not isinstance(value, Decimal) or not Decimal(spec["min"]) <= value <= Decimal(spec["max"]):
            raise ValueError("Money outside its bounds")
        scaled = value.quantize(Decimal(1).scaleb(-spec["scale"]))
        if scaled != value:
            raise ValueError("Money would lose precision")
        return str(abs(scaled) if scaled == 0 else scaled)

    def _integer(self, key, value):
        low, high = self.rules["integers"][key]
        return type(value) is int and low <= value <= high

    def validate(self, raw: dict | None, as_of: datetime, *, repair: bool = False) -> Validation:
        if raw is None:
            return Validation(reason="MALFORMED_JSON")
        doc = deepcopy(raw)
        fields = self.rules["fields"]
        legacy = tuple(key for key in fields if key not in doc and "legacy_if_absent" in fields[key])
        for key in legacy:
            doc[key] = fields[key]["legacy_if_absent"]
        for key in ("event_id", "user_id", "session_id", "schema_version"):
            spec = fields[key]
            value = doc.get(key)
            if not _text(value, spec.get("max_length", 128)) or ("regex" in spec and not re.fullmatch(spec["regex"], value)):
                return Validation(reason=spec["reason"])
        event = doc.get("event_type")
        event_rules = self.rules["payload"]
        if not isinstance(event, str) or event not in event_rules:
            return Validation(reason="INVALID_EVENT_TYPE")
        source = doc.get("source")
        system_source = self.rules["system_event_sources"].get(event)
        if system_source:
            allowed = (system_source,)
        else:
            allowed = fields["source"]["values"]
        if source not in allowed and "source" not in legacy:
            return Validation(reason=fields["source"]["reason"])

        try:
            repair_time = repair and self.rules["repair"]["timestamp_explicit_offset"]
            event_time, doc["event_timestamp"], event_nanos = _timestamp(doc.get("event_timestamp"), repair_time)
            ingest_time, doc["ingested_at"], ingest_nanos = _timestamp(doc.get("ingested_at"), repair_time)
            minimum, _, _ = _timestamp(self.rules["timestamp"]["minimum"], False)
            skew = timedelta(seconds=self.rules["timestamp"]["max_future_seconds"])
            if (event_time < minimum or ingest_time < minimum
                    or (event_time, event_nanos[6:]) > (ingest_time + skew, ingest_nanos[6:])
                    or (ingest_time, ingest_nanos[6:]) > (as_of + skew, "000")):
                raise ValueError("Timestamp outside its bounds")
        except (ValueError, OverflowError):
            return Validation(reason="INVALID_TIMESTAMP")
        # Keep sub-microsecond ingest precision for comparison while Spark stores microseconds.
        doc["ingested_at"] = doc["ingested_at"][:-1] + ingest_nanos[6:] + "Z"
        doc["event_timestamp"] = doc["event_timestamp"][:-1] + event_nanos[6:] + "Z"

        payload = doc.get("payload")
        if not isinstance(payload, dict):
            return Validation(reason="INVALID_PAYLOAD")
        required = event_rules[event]
        if any(payload.get(key) is None for key in required):
            return Validation(reason="INVALID_PAYLOAD")
        fix_money = repair and self.rules["repair"]["decimal_separators"]
        try:
            for key in self.rules["money"]["fields"]:
                if payload.get(key) is not None:
                    payload[key] = self._money(payload[key], fix_money)
            for key in ("items", "abandoned_items"):
                items = payload.get(key)
                if items is None:
                    continue
                if not isinstance(items, list) or not items:
                    return Validation(reason="INVALID_PAYLOAD")
                for item in items:
                    if (not isinstance(item, dict) or not _text(item.get("product_id"))
                            or not self._integer("quantity", item.get("quantity")) or item.get("unit_price") is None):
                        return Validation(reason="INVALID_PAYLOAD")
                    item["unit_price"] = self._money(item["unit_price"], fix_money)
        except (ValueError, DecimalException):
            return Validation(reason=self.rules["money"]["reason"])
        for key in self.rules["integers"]:
            if payload.get(key) is not None and not self._integer(key, payload[key]):
                return Validation(reason="INVALID_INTEGER")
        if any(kind == "text" and not _text(payload[key], 200 if key == "keyword" else 128)
               for key, kind in required.items()):
            return Validation(reason="INVALID_PAYLOAD")
        filters = payload.get("filters")
        if filters is not None and (not isinstance(filters, dict) or not 1 <= len(filters) <= self.rules["filters_max_keys"]):
            return Validation(reason="INVALID_PAYLOAD")
        if payload.get("currency") is not None and not _text(payload["currency"], 16):
            return Validation(reason="INVALID_PAYLOAD")
        return Validation(document=doc, legacy=legacy)
