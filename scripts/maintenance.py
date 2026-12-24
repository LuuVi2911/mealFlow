"""Owner-local maintenance. Outbox and diagnostic deletion is deliberately unavailable."""

import argparse
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import unquote, urlsplit

from demo_local import STATEFUL

DIAGNOSTICS = {
    "order": "workflow",
    "restaurant": "kitchen",
    "delivery": "delivery",
    "notification": "notification",
    "payment": "payment",
    "search": "search",
}
MODES = ("dry-run", "displays", "vacuum-status", "index-review")
VACUUM = """
SELECT json_build_object('autovacuum',current_setting('autovacuum'),
 'track_counts',current_setting('track_counts'),'workers',
 (SELECT count(*) FROM pg_stat_activity WHERE backend_type='autovacuum worker'),
 'max_workers',current_setting('autovacuum_max_workers'),
 'long_transactions',(SELECT count(*) FROM pg_stat_activity WHERE xact_start < now()-interval '1 minute'),
 'slots',(SELECT count(*) FROM pg_replication_slots),
 'tables',json_agg(json_build_object('table',relname,'dead',n_dead_tup,'live',n_live_tup,
 'last_autoanalyze',last_autoanalyze,'last_autovacuum',last_autovacuum,
 'xid_age',age((SELECT relfrozenxid FROM pg_class WHERE oid=relid)))))
FROM pg_stat_user_tables WHERE schemaname='public';
"""
INDEXES = """
SELECT json_agg(json_build_object('index',s.indexrelname,'table',s.relname,
 'bytes',pg_relation_size(s.indexrelid),'scans',s.idx_scan,'valid',i.indisvalid,
 'ready',i.indisready,'unique',i.indisunique,
 'dead_fraction_proxy',t.n_dead_tup::numeric/nullif(t.n_live_tup+t.n_dead_tup,0)))
FROM pg_stat_user_indexes s JOIN pg_index i ON i.indexrelid=s.indexrelid
JOIN pg_stat_user_tables t ON t.relid=s.relid WHERE s.schemaname='public';
"""
HEADER = r"""
SET timezone='UTC';
SET statement_timeout='15min';
SET lock_timeout='1s';
DO $$ BEGIN
 IF NOT pg_try_advisory_lock(10010) THEN RAISE EXCEPTION 'maintenance in progress'; END IF;
END $$;
SELECT clock_timestamp() - interval '1 month' AS cutoff, pg_current_wal_insert_lsn() AS start_lsn
\gset
"""


def command(owner, mode):
    if owner not in STATEFUL or mode not in MODES or (mode == "displays" and owner != "notification"):
        raise ValueError("unsupported owner or operation")
    sql = (
        HEADER
        + f"""
DO $$ BEGIN
 IF current_user <> '{owner}_maintenance' OR current_setting('is_superuser')='on'
 THEN RAISE EXCEPTION 'use owner maintenance role'; END IF;
END $$;
"""
    )
    if mode == "vacuum-status":
        return sql + VACUUM
    if mode == "index-review":
        return sql + INDEXES
    fields = ["'cutoff', :'cutoff'"]
    if owner != "search":
        fields.append(
            """'outbox_events',(SELECT json_build_object(
            'unpublished',count(*) FILTER(WHERE published_at IS NULL),
            'recent',count(*) FILTER(WHERE published_at >= :'cutoff'),
            'missing_coordinate_archive_or_replay',count(*) FILTER(WHERE published_at < :'cutoff'),
            'eligible',0) FROM outbox_events)"""
        )
    if owner in DIAGNOSTICS:
        table = DIAGNOSTICS[owner] + "_diagnostics"
        fields.append(f"'{table}_missing_resolution_or_disposition',(SELECT count(*) FROM {table})")
    if owner == "notification":
        fields.append(
            """'eligible_displays',(SELECT count(*) FROM expirable_displays WHERE read_at < :'cutoff'),
            'protected_displays',(SELECT count(*) FROM notifications WHERE expired_at IS NULL)
                 -(SELECT count(*) FROM expirable_displays WHERE read_at < :'cutoff')"""
        )
    sql += "SELECT json_build_object(" + ",".join(fields) + ");\n"
    if mode == "displays":
        # Each invocation commits one ordered batch. No persistent destructive loop.
        sql += """
DO $$ BEGIN
 IF EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock')
 OR EXISTS (SELECT FROM pg_stat_replication WHERE replay_lsn IS NULL OR
            pg_wal_lsn_diff(pg_current_wal_lsn(),replay_lsn)>16777216)
 THEN RAISE EXCEPTION 'lock or replica pressure'; END IF;
END $$;
SELECT json_build_object('expired',expire_notification_displays(:'cutoff'));
"""
    return (
        sql
        + "SELECT json_build_object('wal_bytes',pg_wal_lsn_diff(pg_current_wal_insert_lsn(),:'start_lsn'));"
    )


def connection(url):
    parsed = urlsplit(url)
    if parsed.scheme not in ("postgres", "postgresql") or parsed.hostname not in ("localhost", "127.0.0.1"):
        raise ValueError("expected local PostgreSQL URL")
    return {
        "PATH": os.environ["PATH"],
        "PGHOST": parsed.hostname,
        "PGPORT": str(parsed.port or 5432),
        "PGDATABASE": unquote(parsed.path[1:]),
        "PGUSER": unquote(parsed.username),
        "PGPASSWORD": unquote(parsed.password),
        "PGCONNECT_TIMEOUT": "5",
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("owner", choices=STATEFUL)
    parser.add_argument("mode", choices=MODES)
    args = parser.parse_args()
    sql = command(args.owner, args.mode)
    env = connection(os.environ[args.owner.upper() + "_MAINTENANCE_DATABASE_URL"])
    if args.mode == "displays":
        if (
            os.getenv("MEALFLOW_RESTORE_REPLAY_VERIFIED") != "yes"
            or int(os.getenv("MEALFLOW_DB_FREE_BYTES", "0")) < 1073741824
        ):
            parser.error("restore and replay evidence and at least 1 GiB free database space required")
    state = Path(".local/maintenance") / f"{args.owner}-{args.mode}.json"
    state.parent.mkdir(parents=True, exist_ok=True)
    start = time.time()
    previous = json.loads(state.read_text())["last_success"] if state.exists() else None
    interval = 7 if args.mode == "index-review" else 1
    print(
        json.dumps(
            {
                "previous_success": previous,
                "missed_cycle": previous is None or start - previous > 86400 * interval,
            }
        ),
        flush=True,
    )
    subprocess.run(
        ["psql", "-XAtqw", "-v", "ON_ERROR_STOP=1"], input=sql, text=True, env=env, timeout=900, check=True
    )
    end = time.time()
    report = json.dumps({"last_success": end, "duration_seconds": end - start})
    temp = state.with_suffix(f".{os.getpid()}.tmp")
    temp.write_text(report)
    temp.replace(state)
    print(report)


if __name__ == "__main__":
    main()
