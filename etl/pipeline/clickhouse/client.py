"""ClickHouse HTTP transport."""
import os
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def query(sql, body=b"", *, parameters=None):
    host = os.getenv("CLICKHOUSE_HOST", "127.0.0.1")
    port = os.getenv("CLICKHOUSE_PORT", "8123")
    params = urlencode({"query": sql, "date_time_input_format": "best_effort",
                        "wait_end_of_query": "1", "input_format_skip_unknown_fields": "0",
                        **{f"param_{key}": value for key, value in (parameters or {}).items()}})
    request = Request(f"http://{host}:{port}/?{params}", data=body, headers={
        "X-ClickHouse-User": os.getenv("CLICKHOUSE_USER", "warehouse"),
        "X-ClickHouse-Key": os.getenv("CLICKHOUSE_PASSWORD", "warehouse_local"),
        "Content-Type": "application/octet-stream",
    })
    try:
        with urlopen(request, timeout=300) as response:
            return response.read().decode().strip()
    except HTTPError as exc:
        raise RuntimeError(exc.read().decode()[:2000]) from exc
