"""FI-29. A disposable primary and physical standby, each on a private loopback port."""
import os
from pathlib import Path
import secrets
import subprocess
import uuid

from demo_local import run
from demo_workflow import require, wait_for
from maintenance import connection
from verify_maintenance import sql

IMAGE = "postgres:17.6-alpine"
ROOT = Path(__file__).resolve().parents[1]
FOOD = "00000000-0000-4000-8000-000000000601"


def main():
    network = "mealflow-x06-" + uuid.uuid4().hex[:12]
    primary, standby = network + "-writer", network + "-reader"
    password, writer, reader, replication = (secrets.token_hex(24) for _ in range(4))
    created = []

    def start(name, variables, *command):
        run(["docker", "run", "--rm", "-d", "--name", name, "--network", network,
             "--user", "postgres", "-p", "127.0.0.1::5432", *(flag for key in variables for flag in ("-e", key)),
             IMAGE, *command], env={**os.environ, **variables}, capture=True)
        created.append(name)
        port = run(["docker", "port", name, "5432/tcp"], capture=True).rsplit(":", 1)[1]
        url = f"postgres://postgres:{password}@127.0.0.1:{port}/postgres?sslmode=disable"
        wait_for("PostgreSQL startup", lambda: subprocess.call(
            ["pg_isready", "-q"], env=connection(url)) == 0, timeout=90)
        return url

    run(["docker", "network", "create", network], capture=True)
    try:
        upstream = start(primary, {"POSTGRES_PASSWORD": password})
        admin = connection(upstream)
        run(["go", "run", "./cmd/restaurant-service", "migrate"], cwd=ROOT / "restaurant-service",
            env={**os.environ, "GOWORK": "off", "RESTAURANT_MIGRATION_DATABASE_URL": upstream})
        sql(admin, f"""
        CREATE ROLE catalog_writer LOGIN PASSWORD '{writer}';
        CREATE ROLE catalog_reader LOGIN PASSWORD '{reader}';
        CREATE ROLE replicator LOGIN REPLICATION PASSWORD '{replication}';
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO catalog_writer;
        GRANT SELECT ON restaurants,menus,food_items TO catalog_reader;
        GRANT EXECUTE ON FUNCTION browse_lag_us(uuid) TO catalog_reader;
        ALTER ROLE catalog_reader SET default_transaction_read_only=on;
        """)
        sql(admin, (ROOT / "restaurant-service/internal/repository/fixtures/catalog.sql").read_text())
        run(["docker", "exec", primary, "sh", "-ec",
             """echo 'host replication replicator samenet scram-sha-256' >> "$PGDATA/pg_hba.conf"
             pg_ctl reload"""], capture=True)
        replica = start(standby, {"PGPASSWORD": replication, "UPSTREAM": primary, "PGDATA": "/tmp/replica"}, "sh", "-ec", """
            mkdir -p "$PGDATA"; chmod 700 "$PGDATA"
            pg_basebackup -c fast -h "$UPSTREAM" -U replicator -D "$PGDATA" -X stream -R -w
            exec postgres -c listen_addresses='*'
        """)
        secondary = connection(replica)
        require(sql(secondary, "SELECT pg_is_in_recovery()") == "t", "missing standby")
        env = {**os.environ, "GOWORK": "off", "X06_ADMIN": replica,
               "X06_WRITER": upstream.replace("postgres:" + password, "catalog_writer:" + writer),
               "X06_READER": replica.replace("postgres:" + password, "catalog_reader:" + reader)}
        report = run(["go", "test", "-race", "-tags=standby", "-count=1", "-v", "-run", "^TestPhysicalStandby$",
                      "./internal/repository"], env=env, cwd=ROOT / "restaurant-service", capture=True)
        require("--- PASS: TestPhysicalStandby " in report and "--- SKIP:" not in report, "missing physical check")
        print(report)
        # Drain the only writer login, then sample the final committed WAL position.
        sql(admin, "ALTER ROLE catalog_writer NOLOGIN")
        require(sql(admin, "SELECT count(*) FROM pg_stat_activity WHERE usename='catalog_writer'") == "0",
                "writer sessions remain")
        lsn = sql(admin, "SELECT pg_current_wal_flush_lsn()")
        timeline = sql(admin, "SELECT timeline_id FROM pg_control_checkpoint()")

        def caught_up():
            return sql(secondary, f"""SELECT pg_last_wal_replay_lsn()>='{lsn}'::pg_lsn
                    AND NOT pg_is_wal_replay_paused()
                    AND EXISTS(SELECT FROM pg_stat_wal_receiver WHERE received_tli={int(timeline)}
                    AND status='streaming')""") == "t"

        run(["docker", "pause", primary], capture=True)
        try:
            require(not caught_up(), "unsafe promotion when primary unavailable and standby paused")
            require(sql(secondary, "SELECT pg_is_in_recovery()") == "t", "promoted stale standby")
        finally:
            run(["docker", "unpause", primary], capture=True)
        sql(secondary, "SELECT pg_wal_replay_resume()")
        wait_for("acknowledged WAL replay", caught_up, timeout=30)
        run(["docker", "stop", primary], capture=True)
        created.remove(primary)
        require(sql(secondary, f"SELECT pg_last_wal_replay_lsn()>='{lsn}'::pg_lsn") == "t",
                "lost acknowledged WAL")
        require(sql(secondary, "SELECT pg_promote(true,30)") == "t", "promotion failed")
        require(sql(secondary, f"SELECT unit_price_minor FROM food_items WHERE id='{FOOD}'") == "1500",
                "acknowledged price missing")
        sql(secondary, "ALTER ROLE catalog_writer LOGIN")
        switched = connection(replica.replace("postgres:" + password, "catalog_writer:" + writer))
        require(sql(switched, "SHOW transaction_read_only") == "off", "replacement not writable")
        print("FI-29 fenced switchover, timeline", timeline, "replayed through", lsn, "price 1500")
    finally:
        for name in reversed(created):
            run(["docker", "stop", name], capture=True)
        run(["docker", "network", "rm", network], capture=True)


if __name__ == "__main__":
    main()
