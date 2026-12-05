"""Bounded dependency probes run inside the isolated Compose network."""

from time import monotonic, sleep


def wait_for(name, probe, seconds=60):
    deadline = monotonic() + seconds
    last_error = "probe returned false"
    while monotonic() < deadline:
        try:
            if probe():
                print(f"[PHASE11-CI] READY {name}", flush=True)
                return
            last_error = "probe returned false"
        except Exception as error:
            last_error = f"{type(error).__name__}: {error}"
        sleep(1)
    raise RuntimeError(f"[PHASE11-CI] Timed out waiting for {name}: {last_error}")


def main():
    from confluent_kafka.admin import AdminClient
    from redis import Redis
    from broker import Registry, bootstrap_servers

    servers = bootstrap_servers()
    admin = AdminClient({"bootstrap.servers": servers})
    wait_for(f"Kafka {servers}", lambda: bool(admin.list_topics(timeout=3).brokers))
    registry = Registry()
    wait_for(f"Schema Registry {registry.base}/subjects",
             lambda: isinstance(registry.request("/subjects"), list))
    with Redis(host="streaming-redis", port=6379, socket_timeout=3, socket_connect_timeout=3) as redis:
        wait_for("Redis streaming-redis:6379 PING", redis.ping)


if __name__ == "__main__":
    main()
