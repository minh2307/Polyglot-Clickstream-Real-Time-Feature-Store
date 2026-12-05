"""Realistic e-commerce clickstream journey generator adhering strictly to SRS v1.2 contracts."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import random
from typing import Any
import uuid

CATALOG = [
    {"product_id": "prod_laptop_01", "category": "electronics", "price": Decimal("1499.99"), "brand": "NovaTech"},
    {"product_id": "prod_phone_02", "category": "electronics", "price": Decimal("899.50"), "brand": "Aether"},
    {"product_id": "prod_audio_03", "category": "audio", "price": Decimal("249.00"), "brand": "Sonora"},
    {"product_id": "prod_watch_04", "category": "wearables", "price": Decimal("329.95"), "brand": "Chrono"},
    {"product_id": "prod_desk_05", "category": "accessories", "price": Decimal("79.90"), "brand": "ErgoLab"},
]

SEARCH_TERMS = [
    ("laptop pro", 14),
    ("wireless headphones", 9),
    ("usb c dock", 5),
    ("limited edition mechanical keyboard", 0),
    ("4k oled monitor", 3),
]

PUBLIC_SOURCES = ("web_client", "mobile_client", "simulator")


@dataclass(frozen=True)
class SimulatorOptions:
    sessions: int = 20
    user_pool_size: int = 10
    late_ratio: float = 0.05
    duplicate_ratio: float = 0.05
    seed: int = 42


def _iso_z(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def generate_events(
    options: SimulatorOptions,
    now_utc: datetime | None = None,
    *,
    deterministic_limit: int | None = None,
) -> list[dict[str, Any]]:
    """Generates multi-step user journeys spanning all 7 client event types."""
    rng = random.Random(options.seed)
    base_now = (now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    generated: list[dict[str, Any]] = []

    id_rng = random.Random(options.seed)
    def new_id() -> str:
        if deterministic_limit is None:
            return uuid.uuid4().hex
        return f"{id_rng.getrandbits(128):032x}"

    for s_idx in range(options.sessions):
        user_id = f"user_sim_{(s_idx % max(1, options.user_pool_size)) + 1:03d}"
        session_id = f"sess_sim_{options.seed}_{s_idx + 1:04d}_{new_id()[:6]}"
        source = rng.choice(PUBLIC_SOURCES)

        # Keep timestamps within the past 45 minutes by default, with optional 6-15 min lag.
        cursor = base_now - timedelta(seconds=rng.randint(30, 1200))
        if rng.random() < options.late_ratio:
            cursor = base_now - timedelta(minutes=rng.randint(7, 20))

        def next_ts() -> str:
            nonlocal cursor
            cursor = cursor + timedelta(seconds=rng.randint(2, 15))
            if cursor > base_now:
                cursor = base_now - timedelta(seconds=1)
            return _iso_z(cursor)

        context = {
            "device": {"type": rng.choice(["desktop", "mobile"]), "os": rng.choice(["linux", "android", "ios"])},
            "utm": {"source": rng.choice(["organic", "google", "newsletter"]), "campaign": "q4_demo"},
            "page_path": "/catalog",
        }

        # 1. Search & optional filter
        keyword, result_count = rng.choice(SEARCH_TERMS)
        generated.append(
            {
                "event_id": f"evt_{new_id()[:20]}",
                "schema_version": "1.0",
                "event_type": "search_query",
                "source": source,
                "user_id": user_id,
                "session_id": session_id,
                "event_timestamp": next_ts(),
                "payload": {"keyword": keyword, "result_count": result_count},
                "context": context,
            }
        )
        if rng.random() < 0.6:
            generated.append(
                {
                    "event_id": f"evt_{new_id()[:20]}",
                    "schema_version": "1.0",
                    "event_type": "filter_applied",
                    "source": source,
                    "user_id": user_id,
                    "session_id": session_id,
                    "event_timestamp": next_ts(),
                    "payload": {"filters": {"in_stock": True, "brand": rng.choice(CATALOG)["brand"]}},
                    "context": context,
                }
            )

        # 2. Product views (1 to 3)
        viewed = rng.sample(CATALOG, k=rng.randint(1, 3))
        for item in viewed:
            generated.append(
                {
                    "event_id": f"evt_{new_id()[:20]}",
                    "schema_version": "1.0",
                    "event_type": "product_view",
                    "source": source,
                    "user_id": user_id,
                    "session_id": session_id,
                    "event_timestamp": next_ts(),
                    "payload": {
                        "product_id": item["product_id"],
                        "category": item["category"],
                        "price": float(item["price"]),
                        "brand": item["brand"],
                        "currency": "USD",
                    },
                    "context": dict(context, page_path=f"/products/{item['product_id']}"),
                }
            )

        # 3. Add to cart (65% of sessions)
        if rng.random() < 0.65:
            primary = viewed[0]
            qty = rng.randint(1, 2)
            generated.append(
                {
                    "event_id": f"evt_{new_id()[:20]}",
                    "schema_version": "1.0",
                    "event_type": "add_to_cart",
                    "source": source,
                    "user_id": user_id,
                    "session_id": session_id,
                    "event_timestamp": next_ts(),
                    "payload": {
                        "product_id": primary["product_id"],
                        "quantity": qty,
                        "unit_price": float(primary["price"]),
                        "category": primary["category"],
                        "currency": "USD",
                    },
                    "context": dict(context, page_path="/cart"),
                }
            )

            # Optional remove_from_cart if qty > 1
            if qty == 2 and rng.random() < 0.3:
                generated.append(
                    {
                        "event_id": f"evt_{new_id()[:20]}",
                        "schema_version": "1.0",
                        "event_type": "remove_from_cart",
                        "source": source,
                        "user_id": user_id,
                        "session_id": session_id,
                        "event_timestamp": next_ts(),
                        "payload": {"product_id": primary["product_id"], "quantity": 1},
                        "context": dict(context, page_path="/cart"),
                    }
                )
                qty = 1

            # 4. Checkout started (55% of cart sessions) -> checkout completed (70% of started)
            if rng.random() < 0.55:
                cart_total = (primary["price"] * qty).quantize(Decimal("0.01"))
                checkout_items = [
                    {"product_id": primary["product_id"], "quantity": qty, "unit_price": float(primary["price"])}
                ]
                generated.append(
                    {
                        "event_id": f"evt_{new_id()[:20]}",
                        "schema_version": "1.0",
                        "event_type": "checkout_started",
                        "source": source,
                        "user_id": user_id,
                        "session_id": session_id,
                        "event_timestamp": next_ts(),
                        "payload": {"cart_value": float(cart_total), "item_count": qty, "items": checkout_items},
                        "context": dict(context, page_path="/checkout"),
                    }
                )
                if rng.random() < 0.70:
                    generated.append(
                        {
                            "event_id": f"evt_{new_id()[:20]}",
                            "schema_version": "1.0",
                            "event_type": "checkout_completed",
                            "source": source,
                            "user_id": user_id,
                            "session_id": session_id,
                            "event_timestamp": next_ts(),
                            "payload": {
                                "order_id": f"ord_{new_id()[:12]}",
                                "total_amount": float(cart_total),
                                "item_count": qty,
                                "items": checkout_items,
                                "payment_method": "card",
                                "currency": "USD",
                            },
                            "context": dict(context, page_path="/checkout/complete"),
                        }
                    )

        if options.duplicate_ratio > 0 and generated and rng.random() < options.duplicate_ratio:
            generated.append(dict(generated[-1]))

        if deterministic_limit is not None and len(generated) >= deterministic_limit:
            break

    return generated
