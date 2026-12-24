"""X10 tests run only on a fresh synthetic LocalStack and a restored copy."""

import json
import secrets
import subprocess
import sys
import time
from contextlib import contextmanager

from demo_local import LocalStack, ROOT, STATEFUL
from demo_workflow import (
    Stream,
    delivery_timeline,
    publish_catalog,
    register_accounts,
    request,
    require,
    verify_archive,
    wait_for,
)
from maintenance import command, connection, DIAGNOSTICS

PSQL = ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1"]


def sql(env, query):
    result = subprocess.run(PSQL, env=env, input=query, capture_output=True, text=True, timeout=60)
    if result.returncode:
        raise RuntimeError(result.stderr[:500])
    return result.stdout.strip()


@contextmanager
def barrier(env, query):
    with subprocess.Popen(PSQL, env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
        try:
            process.stdin.write(
                "BEGIN; SET LOCAL idle_in_transaction_session_timeout='45s';" + query + "\nSELECT 'ready';\n"
            )
            process.stdin.flush()
            require(process.stdout.readline().strip() == "ready", "barrier unavailable")
            yield
        finally:
            process.stdin.close()
            process.wait(timeout=10)


def role(stack, owner):
    admin = connection(stack.dsn(owner, admin=True))
    user = owner + "_maintenance"
    secret = secrets.token_hex(24)
    grants = []
    if owner != "search":
        grants.append("outbox_events")
    if owner in DIAGNOSTICS:
        grants.append(DIAGNOSTICS[owner] + "_diagnostics")
    if owner == "notification":
        grants.extend(["notifications", "expirable_displays"])
    sql(
        admin,
        f"CREATE ROLE {user} LOGIN PASSWORD '{secret}';"
        f"GRANT CONNECT ON DATABASE mealflow_{owner} TO {user};"
        f"GRANT SELECT ON {','.join(grants)} TO {user};",
    )
    url = stack.dsn(owner)
    url = "postgres://" + user + ":" + secret + "@" + url.split("@")[1]
    result = subprocess.run(
        [sys.executable, "-B", ROOT / "scripts/maintenance.py", owner, "dry-run"],
        cwd=stack.directory,
        env={**stack.env, owner.upper() + "_MAINTENANCE_DATABASE_URL": url},
        capture_output=True,
        text=True,
        timeout=30,
    )
    require(result.returncode == 0, "dry run failed " + result.stderr[:300])
    report = json.loads(result.stdout.splitlines()[1])
    require("cutoff" in report and ("outbox_events" in report) == (owner != "search"), "missing scope")
    print(owner, report, flush=True)
    return connection(url)


def restore_and_expire(stack, reader):
    admin = connection(stack.dsn("notification", admin=True))
    copy = {**admin, "PGDATABASE": "restore_x10"}
    sql(admin, "CREATE DATABASE restore_x10;")
    backup = stack.directory / "fixture.dump"
    subprocess.run(["pg_dump", "-Fc", "-f", backup], env=admin, check=True, timeout=60)
    subprocess.run(["pg_restore", "-e", "-d", "restore_x10", backup], env=copy, check=True, timeout=60)
    for env in (admin, copy):
        require(sql(env, "SELECT count(*) FROM processed_events") != "0", "empty replay fixture")
    fingerprint = """SELECT count(*),md5(string_agg(event_id||encode(fingerprint,'hex'),',' ORDER BY event_id))
                     FROM processed_events"""
    restored = sql(copy, fingerprint)
    require(restored == sql(admin, fingerprint), "backup lost replay identities")
    reader = {**reader, "PGDATABASE": "restore_x10"}
    sql(
        copy,
        """GRANT CONNECT ON DATABASE restore_x10 TO notification_maintenance;
        GRANT EXECUTE ON FUNCTION expire_notification_displays(timestamptz) TO notification_maintenance;
        SET timezone='UTC';
        CREATE TEMP TABLE fixture AS SELECT n,md5('fixture'||n)::uuid id FROM generate_series(1,506) n;
        INSERT INTO recipient_cursors VALUES(md5('recipient')::uuid,506,0);
        INSERT INTO notifications(id,source_event_id,recipient_id,channel,cursor,order_id,source_type,
                                  correlation_id,payload,created_at,read_at)
        SELECT id,id::text,md5('recipient')::uuid,'IN_APP',n,id,'delivery.offer-created','x','{"label":"x"}',
          '2024-01-01', CASE WHEN n<506 THEN timestamptz '2024-02-29 02:15Z' +
            CASE n WHEN 502 THEN interval '0' WHEN 503 THEN interval '1 microsecond'
            ELSE interval '-1 microsecond' END END FROM fixture;
        INSERT INTO notification_deliveries(id,notification_id,status,created_at,next_attempt_at,terminal_at)
        SELECT id,id,CASE WHEN n=504 THEN 'PENDING' ELSE 'SUCCEEDED' END,'2024-01-01','2024-01-01',
          CASE WHEN n<>504 THEN timestamptz '2024-01-02' END FROM fixture;
        INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,order_id,aggregate_version,
                                  ordinal,event_bytes,published_at)
        SELECT gen_random_uuid(),'mealflow.notification.events.v1',id::text,id,id,v,0,'x',
          CASE WHEN n<>505 THEN timestamptz '2024-01-03' END FROM fixture CROSS JOIN generate_series(1,2) v;""",
    )
    require(
        sql(
            reader,
            """SET timezone='UTC'; SELECT
        timestamptz '2027-03-31 02:15Z'-interval '1 month'=timestamptz '2027-02-28 02:15Z'
        AND timestamptz '2024-03-31 02:15Z'-interval '1 month'=timestamptz '2024-02-29 02:15Z'""",
        )
        == "t",
        "month-end boundary",
    )
    expire = "SELECT expire_notification_displays('2024-02-29 02:15Z')"
    with barrier(copy, "DO $$ BEGIN PERFORM pg_advisory_xact_lock(10010); END $$;"):
        try:
            sql(reader, expire)
        except RuntimeError as err:
            require("maintenance in progress" in str(err), "wrong overlap rejection")
        else:
            raise AssertionError("overlapping maintenance admitted")
    with barrier(
        copy, "DO $$ BEGIN PERFORM 1 FROM notifications WHERE id=md5('fixture1')::uuid FOR UPDATE; END $$;"
    ):
        require(sql(reader, expire) == "500", "batch limit or eligibility")
        require(sql(reader, expire) == "0", "locked display was not skipped")
    require(sql(reader, expire) == "1" and sql(reader, expire) == "0", "resume after disconnect")
    require(
        sql(
            copy,
            """SELECT count(*) FROM notifications WHERE recipient_id=md5('recipient')::uuid
                       AND cursor>=502 AND expired_at IS NULL AND payload<>'{}'""",
        )
        == "5",
        "protected rows lost",
    )
    require(sql(copy, fingerprint) == restored, "cleanup changed receipts")
    report = [json.loads(line) for line in sql(reader, command("notification", "displays")).splitlines()]
    require(report[1]["expired"] == 2, "current clock did not expire remaining old reads")
    print("restored copy", report)
    print("FI-36 restored backup, month-end boundaries, lock exclusion, batches 500/0/1/0, five protected")


def churn(stack, reader, checkout):
    env = connection(stack.dsn("order", admin=True))
    index = "orders_due_drafts_idx"
    sql(env, "ALTER SYSTEM SET autovacuum_naptime='1s';")
    sql(env, "SELECT pg_reload_conf();")
    sql(
        env,
        """ALTER TABLE outbox_events SET (autovacuum_vacuum_scale_factor=0.02,
        autovacuum_analyze_scale_factor=0.01,autovacuum_vacuum_threshold=1,autovacuum_analyze_threshold=1);
        INSERT INTO orders(id,customer_id,status,version,created_at,expires_at,correlation_id)
        SELECT md5(n::text)::uuid,md5(n::text)::uuid,'EXPIRED',1,now(),now()+interval '5 min','x10'
        FROM generate_series(1,1000) n;
        INSERT INTO outbox_events(event_id,topic,partition_key,aggregate_id,aggregate_version,
                                  ordinal,event_bytes,published_at)
        SELECT id,'mealflow.order.events.v1',id::text,id,1,0,'x',clock_timestamp()
        FROM orders WHERE correlation_id='x10';""",
    )

    def stats():
        data = json.loads(sql(reader, command("order", "vacuum-status")))
        return next(t for t in data["tables"] if t["table"] == "outbox_events")

    def indexes():
        return json.loads(sql(reader, command("order", "index-review")))

    def plan():
        return json.loads(
            sql(
                env,
                """EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT * FROM orders
            WHERE status='DRAFT' AND expires_at<=now() ORDER BY expires_at,id LIMIT 1 FOR UPDATE SKIP LOCKED""",
            )
        )

    before = stats()
    initial = plan()
    rebuild = "REINDEX INDEX CONCURRENTLY " + index
    with barrier(env, "LOCK TABLE orders IN ROW EXCLUSIVE MODE;"):
        with subprocess.Popen(
            [*PSQL, "-c", rebuild],
            env={**env, "PGAPPNAME": "x10-rebuild", "PGOPTIONS": "-c statement_timeout=45s"},
            stderr=subprocess.PIPE,
        ) as proc:
            wait_for(
                "concurrent build waiting",
                lambda: sql(
                    env,
                    """SELECT count(*) FROM pg_stat_progress_create_index p
                JOIN pg_stat_activity a USING(pid) WHERE a.application_name='x10-rebuild' AND phase LIKE 'waiting%'""",
                )
                == "1",
                20,
            )
            sql(env, "UPDATE outbox_events SET published_at=clock_timestamp() WHERE event_id=aggregate_id;")
            start = time.monotonic()
            result = checkout()
            latency = (time.monotonic() - start) * 1000
            require(
                sql(
                    env,
                    "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name='x10-rebuild'",
                )
                == "t",
                "reindex not interrupted",
            )
            require(proc.wait(timeout=10) != 0, "reindex completed unexpectedly")
    invalid = [i["index"] for i in indexes() if not i["valid"]]
    require(invalid == [index + "_ccnew"], "unexpected invalid indexes " + str(invalid))
    sql(env, "DROP INDEX CONCURRENTLY orders_due_drafts_idx_ccnew")
    dirty = stats()
    vacuumed = wait_for(
        "automatic vacuum and analyze",
        lambda: (
            s
            if (s := stats())["last_autovacuum"]
            and s["last_autoanalyze"]
            and s["last_autovacuum"] != before["last_autovacuum"]
            and s["dead"] < 1000
            else None
        ),
        120,
    )
    sql(env, rebuild)
    health = indexes()
    require(
        all(i["valid"] and i["ready"] for i in health)
        and any(i["unique"] and i["index"] == "orders_pkey" for i in health),
        "invalid guards",
    )
    require(
        sql(env, "SELECT count(*) FROM outbox_events WHERE event_id=aggregate_id") == "1000",
        "lost churn writes",
    )
    print(
        "FI-37",
        json.dumps(
            dict(
                before=before,
                dirty=dirty,
                vacuumed=vacuumed,
                invalid=invalid,
                checkout_ms=latency,
                plans=[initial, plan()],
            )
        ),
        flush=True,
    )
    return result


def main():
    stack = LocalStack()
    failed = True
    try:
        stack.start()
        roles = {owner: role(stack, owner) for owner in STATEFUL}
        for owner in ("delivery", "notification"):
            table = "delivery_offers" if owner == "delivery" else "notification_deliveries"
            sql(
                connection(stack.dsn(owner, admin=True)),
                f"ALTER TABLE {table} SET (autovacuum_vacuum_scale_factor=0.02,autovacuum_analyze_scale_factor=0.01)",
            )
        tokens, ids = register_accounts(stack)
        publish_catalog(stack, tokens["owner"])

        def operation(path, token, body, key, correlation):
            def send():
                return request(
                    stack.base,
                    "POST",
                    path + "/checkout",
                    token=token,
                    body=body,
                    key=key,
                    correlation=correlation,
                )[1]

            paid = churn(stack, roles["order"], send)
            restore_and_expire(stack, roles["notification"])
            return paid, send()

        with Stream(stack.base, tokens["customer"]) as stream:
            order = delivery_timeline(stack, tokens, ids, stream, True, 1, checkout_operation=operation)
        verify_archive(stack, order["orderId"], order["correlationId"], order["finalVersion"])
        print("X10-AC1", order["orderId"], order["finalStatus"], len(order["archive"]))
        failed = False
    finally:
        stack.close(failed)


if __name__ == "__main__":
    main()
