"""Archive selected Prometheus counters for the PostgreSQL dashboard."""
import os
import time
from datetime import datetime, timezone

import httpx
import psycopg

from .shared import logger

log = logger("collector")
QUERY = '{__name__=~"iot_(accepted_total|processed_total|rejected_total|alerts_total|outbox_pending|sent_total)"}'


def snapshot(client):
    response = client.get("/api/v1/query", params={"query": QUERY})
    response.raise_for_status()
    rows = []
    for item in response.json()["data"]["result"]:
        metric = item["metric"]
        ts, value = item["value"]
        rows.append((datetime.fromtimestamp(ts, timezone.utc), metric["job"],
                     metric["__name__"], metric.get("rule", ""), float(value)))
    if rows:
        with psycopg.connect(os.environ["PG_DSN"], connect_timeout=5) as conn:
            with conn.cursor() as cur:
                cur.executemany("INSERT INTO samples (ts, service, metric, rule, value) "
                                "VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING", rows)
            conn.execute("DELETE FROM samples WHERE ts < now() - interval '7 days'")
    return len(rows)


if __name__ == "__main__":
    with httpx.Client(base_url="http://prometheus:9090", timeout=5) as client:
        while True:
            try:
                log("snapshot", rows=snapshot(client))
            except (httpx.HTTPError, psycopg.Error) as exc:
                log("snapshot_failed", error=type(exc).__name__)
            time.sleep(10)
