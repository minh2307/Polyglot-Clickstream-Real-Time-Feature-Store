"""DuckDB connection factory enforcing memory_limit, threads, and UTC timezone."""

import duckdb


def create_duckdb_connection(
    memory_limit: str = "768MB",
    threads: int = 4,
    database: str = ":memory:",
) -> duckdb.DuckDBPyConnection:
    """Opens an in-memory DuckDB connection configured for the 1024M container budget."""
    conn = duckdb.connect(database=database)
    conn.execute(f"SET memory_limit='{memory_limit}';")
    conn.execute(f"SET threads={int(threads)};")
    conn.execute("SET TimeZone='UTC';")
    return conn
