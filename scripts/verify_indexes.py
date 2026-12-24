"""FI-35. Measure the installed indexes with the SQL shipped by sqlc."""
import json
import re
import subprocess
import tempfile
import time
from pathlib import Path

EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "
EARLY = "'2026-01-01 11:59Z'"
NOW = "'2026-01-01 12:01Z'"
LATE = "'2026-01-01 12:06Z'"
ZERO = "'00000000-0000-0000-0000-000000000000'"

# Each SELECT reads the same deterministic series. Only one row in 100 is active.
SEEDS = {
    "order": {
        "orders": """(id,customer_id,status,version,created_at,expires_at,correlation_id)
            SELECT k,k,CASE WHEN active THEN 'DRAFT' ELSE 'EXPIRED' END,1,ts,ts+interval '5 min','x'""",
    },
    "delivery": {
        "deliveries": """(id,order_id,delivery_ref,pickup_id,pickup_zone,destination_zone,
                route_version,status,version,created_at,dispatch_deadline,correlation_id,
                request_event_id,terms_fingerprint,next_match_at)
            SELECT k,k,k,'a','z','b',1,CASE WHEN active THEN 'WAITING_FOR_DRIVER' ELSE 'FAILED' END,
                1,ts,ts+interval '5 min','x',k::text,repeat('x',32)::bytea,ts""",
        "delivery_offers": """(id,delivery_id,driver_id,round_no,status,version,reserved_at,expires_at)
            SELECT k,k,k,1,CASE WHEN active THEN 'PENDING' ELSE 'EXPIRED' END,
                1,ts,ts+interval '30 sec'""",
        "driver_availability": """(driver_id,zone_id,status,version,available_since,updated_at)
            SELECT k,'z',CASE WHEN active THEN 'AVAILABLE' ELSE 'OFFLINE' END,1,
                CASE WHEN active THEN ts END,ts""",
    },
    "notification": {
        "notification_deliveries": """(id,notification_id,status,created_at,next_attempt_at,
                lease_token,lease_until,terminal_at)
            SELECT k,k,CASE WHEN n%200=0 THEN 'LEASED' WHEN active THEN 'PENDING' ELSE 'SUCCEEDED' END,
                ts,ts,CASE WHEN n%200=0 THEN k END,CASE WHEN n%200=0 THEN ts END,
                CASE WHEN NOT active THEN ts END""",
    },
}


def outbox(owner):
    columns = values = ""
    if owner in ("delivery", "payment", "notification"):
        columns, values = ",order_id", ",k"
    if owner in ("restaurant", "delivery"):
        columns += ",aggregate_kind"
        values += f",'{owner}'"
    return f"""(event_id,topic,partition_key,aggregate_id,aggregate_version,ordinal,
            event_bytes,created_at,published_at{columns})
        SELECT k,'mealflow.{owner}.events.v1',k::text,k,1,0,'x',ts,
            CASE WHEN NOT active THEN ts END{values}"""


def nodes(plan):
    yield plan
    for child in plan.get("Plans", []):
        yield from nodes(child)


def measure(container, owner, size, directory):
    repo = Path(f"{owner}-service/internal/repository")
    migrations = sorted((repo / "migrations").glob("*.up.sql"))
    sql = ["BEGIN;", *(p.read_text() for p in migrations)]
    if owner == "delivery":
        sql.append(f"INSERT INTO drivers SELECT md5(n::text)::uuid FROM generate_series(1,{size}) n;")
    # Omit unrelated outbox and notification parents in the disposable fixture only.

    tables = {**SEEDS.get(owner, {}), "outbox_events": outbox(owner)}
    for table, seed in tables.items():
        if table in ("notification_deliveries", "outbox_events"):
            sql.append("SET LOCAL session_replication_role=replica;")
        sql.append(f"""{EXPLAIN}INSERT INTO {table} {seed}
            FROM (SELECT n, md5(n::text)::uuid k, n%100=0 active,
                timestamptz '2026-01-01 12:00Z' ts FROM generate_series(1,{size}) n) fixture;
            ANALYZE {table};""")
    sql.append("""SET LOCAL session_replication_role=origin;
        SELECT json_agg(json_build_object('name',indexrelid::regclass::text,
            'bytes',pg_relation_size(indexrelid),'unique',indisunique,
            'definition',split_part(pg_get_indexdef(indexrelid),' USING ',2),
            'table',indrelid::regclass::text))
        FROM pg_index WHERE indpred IS NOT NULL AND indisvalid
            AND indrelid IN (SELECT oid FROM pg_class WHERE relnamespace='public'::regnamespace);
        SET LOCAL plan_cache_mode=force_generic_plan;""")
    cases = {}

    def query(file, name, indexes, variants):
        source = (repo / "db" / (file + ".sql.go")).read_text()
        body = re.search(r"-- name: " + name + r" :\w+\n([^`]+)`", source).group(1)
        sql.append(f"PREPARE {name} AS {body};")
        for label, args, expected in variants:
            cases[name + "." + label] = (indexes.split(), expected)
            sql.append(f"{EXPLAIN}EXECUTE {name}{args};")

    if owner == "order":
        query("drafts", "LockDueDrafts", "orders_due_drafts_idx",
              [("empty", f"({EARLY},1)", 0), ("busy", f"({LATE},1)", 1)])
    if owner == "delivery":
        existing = [("available", "(md5('100')::uuid)", 1), ("offline", "(md5('1')::uuid)", 1)]
        query("consent", "GetAvailability", "driver_availability_pkey", existing)
        query("intake", "LockAvailability", "driver_availability_pkey", existing)
        query("consent", "GetPendingOffer", "delivery_offer_pending_delivery_idx",
              [("busy", "(md5('100')::uuid)", 1)])
        query("matching", "LockEligibleDriver", "driver_availability_matching_idx",
              [("empty", f"('missing',{ZERO},1)", 0), ("busy", f"('z',{ZERO},1)", 1)])
        query("consent", "LockDueWaitingDelivery", "deliveries_waiting_deadline_idx",
              [("empty", f"({EARLY})", 0), ("offer", f"({NOW})", 1), ("deadline", f"({LATE})", 1)])
        sql.append("UPDATE delivery_offers SET status='EXPIRED' WHERE status='PENDING'; ANALYZE delivery_offers;")
        query("matching", "LockDueDelivery", "deliveries_due_match_idx",
              [("empty", f"({EARLY})", 0), ("busy", f"({NOW})", 1)])
    if owner == "notification":
        query("sender", "LockDueJob", "notification_delivery_due_idx notification_delivery_lease_due_idx",
              [("empty", f"({EARLY})", 0), ("busy", f"({NOW})", 1)])
    query("outbox", "NextUnpublishedEvent", "outbox_unpublished_idx", [("busy", "", 1)])
    sql.append("""SET LOCAL session_replication_role=replica;
        UPDATE outbox_events SET published_at=created_at WHERE published_at IS NULL;
        SET LOCAL session_replication_role=origin;""")
    cases["NextUnpublishedEvent.empty"] = (["outbox_unpublished_idx"], 0)
    sql.extend([EXPLAIN + "EXECUTE NextUnpublishedEvent;", "ROLLBACK;"])
    output = subprocess.run(["docker", "exec", "-i", container, "psql", "-XqAt",
                             "-U", "postgres", "-v", "ON_ERROR_STOP=1"],
                            input="\n".join(sql), text=True, capture_output=True)
    if output.returncode:
        raise RuntimeError(output.stderr)
    results = []
    data = output.stdout.strip()
    while data:
        value, end = json.JSONDecoder().raw_decode(data)
        results.append(value)
        data = data[end:].lstrip()
    writes = {table: results[i][0] for i, table in enumerate(tables)}
    indexes = results[len(tables)]
    plans = dict(zip(cases, (p[0] for p in results[len(tables)+1:]), strict=True))
    report = {"rows": size, "indexes": indexes, "insert": writes, "plans": plans,
              "rows_per_second": {k: round(size*1000/v["Execution Time"]) for k, v in writes.items()}}
    (directory / f"{owner}-{size}.json").write_text(json.dumps(report, indent=2))
    if len({(i["table"], i["definition"]) for i in indexes}) != len(indexes):
        raise AssertionError(f"{owner}: duplicate partial index")
    if owner == "delivery":
        guards = {"assignments_active_driver_idx", "delivery_offer_pending_driver_idx",
                  "delivery_offer_pending_delivery_idx"}
        if guards - {i["name"] for i in indexes if i["unique"]}:
            raise AssertionError("missing assignment or offer guard")
    for name, result in plans.items():
        plan = result["Plan"]
        paths = {n["Index Name"] for n in nodes(plan) if "Index Name" in n}
        required, rows = cases[name]
        if name.endswith(".offer") and not paths.intersection({"delivery_offer_due_idx",
                                                               "delivery_offer_pending_delivery_idx"}) and size == 100000:
            raise AssertionError("missing pending offer path")
        print(owner, size, name, sorted(paths), plan["Actual Rows"], plan["Shared Hit Blocks"],
              result["Execution Time"], flush=True)
        if plan["Actual Rows"] != rows:
            raise AssertionError(f"{name}: expected {rows} rows")
        if size == 100000 and (set(required) - paths or any(
                n["Node Type"] == "Seq Scan" and n.get("Relation Name") in tables for n in nodes(plan))):
            raise AssertionError(f"{name}: expected selective access via {required}")


def main():
    directory = Path(tempfile.mkdtemp(prefix="mealflow-x09-"))
    print("FI-35 plans, buffers, index bytes and insert rates", directory, flush=True)
    container = subprocess.check_output(["docker", "run", "--rm", "-d", "--network", "none",
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:17.6-alpine"], text=True).strip()
    try:
        for _ in range(60):
            if subprocess.call(["docker", "exec", container, "pg_isready", "-h", "127.0.0.1",
                                "-U", "postgres", "-q"]) == 0:
                break
            time.sleep(1)
        else:
            raise TimeoutError("PostgreSQL startup")
        for owner in ("order", "delivery", "notification", "payment", "restaurant", "user"):
            for size in (200, 100000):
                measure(container, owner, size, directory)
    finally:
        subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    main()
