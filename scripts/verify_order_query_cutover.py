"""Verify the Order Query canary with PostgreSQL, Kafka and authenticated HTTP."""
from contextlib import contextmanager
import json
import secrets
import signal
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from urllib.parse import urlsplit

from demo_local import ROOT, LocalStack, jwt_key_environment, reserve_ports, run
from demo_workflow import request, require, wait_for
from maintenance import connection
from verify_maintenance import sql
from verify_order_query import MODULE, verify


class ReadStack(LocalStack):
    def start(self):
        for module in ("user-service", "order-service", "api-gateway"):
            run(["go", "build", "-o", self.directory / module, f"./cmd/{module}"],
                env={**self.env, "GOWORK": "off"}, cwd=ROOT / module)
        run([ROOT / "scripts/generate-local-jwt-keys.sh"],
            env={**jwt_key_environment(self.env), "MEALFLOW_JWT_KEY_DIR": str(self.directory / "keys")})
        run([*self.compose, "config", "--quiet"], env=self.compose_env)
        self.compose_started = True
        run([*self.compose, "up", "-d", "--wait", "--wait-timeout", "180", "user-db", "order-db", "kafka"],
            env=self.compose_env, timeout=220)
        run([ROOT / "scripts/bootstrap-local-db.sh", "user", "order"], env=self.compose_env)
        for owner in ("user", "order"):
            run([ROOT / f"scripts/bootstrap-{owner}-topic.sh"], env=self.compose_env)
            run([self.directory / f"{owner}-service", "migrate"], env={
                **self.env, f"{owner.upper()}_MIGRATION_DATABASE_URL": self.dsn(owner, admin=True),
            })
        run([self.directory / "user-service", "seed-invitations"], env={
            **self.runtime("user"),
            **{f"USER_{role}_INVITATION_TOKEN": token for role, token in self.invitations.items()},
        })
        for owner in ("user", "order"):
            module = f"{owner}-service"
            self.start_process(module, self.runtime(owner))
            wait_for(f"{module} readiness", lambda: self.ready(module))
        self.start_process("api-gateway", self.gateway_runtime(), command=[])
        wait_for("Gateway readiness", lambda: self.ready("api-gateway"))


def status(base, path, token, *, header="X-Order-Query-Fresh"):
    try:
        with urlopen(Request(base + path, headers={"Authorization": "Bearer " + token}), timeout=2) as response:
            return response.status, response.headers.get(header)
    except HTTPError as error:
        with error:
            return error.code, None


@contextmanager
def physical_standby(stack, migration):
    secret = secrets.token_hex(24)
    reader = secrets.token_hex(24)
    sql(connection(migration), f"""
        CREATE ROLE query_replicator LOGIN REPLICATION PASSWORD '{secret}';
        CREATE ROLE query_reader LOGIN PASSWORD '{reader}';
        ALTER ROLE query_reader SET default_transaction_read_only=on;
        GRANT CONNECT ON DATABASE mealflow_order_query TO query_reader;
        GRANT USAGE ON SCHEMA public TO query_reader;
        GRANT SELECT ON order_views,order_view_history,order_view_diagnostics TO query_reader;
        GRANT EXECUTE ON FUNCTION order_query_replayed(uuid,bigint) TO query_reader;
        GRANT EXECUTE ON FUNCTION order_query_timeline() TO query_runtime;
    """)
    run([*stack.compose, "exec", "-T", "--user", "postgres", "order-db", "sh", "-ec",
         """echo 'host replication query_replicator samenet scram-sha-256' >> "$PGDATA/pg_hba.conf"
         pg_ctl reload"""], env=stack.compose_env)
    name = stack.project + "-query-standby"
    run(["docker", "run", "--rm", "-d", "--name", name, "--network", stack.project + "_default",
         "--user", "postgres", "-p", "127.0.0.1::5432", "-e", "PGPASSWORD",
         "-e", "PGDATA=/tmp/query-standby", "postgres:17.6-alpine", "sh", "-ec",
         """mkdir -p "$PGDATA"; chmod 700 "$PGDATA"
         pg_basebackup -c fast -h order-db -U query_replicator -D "$PGDATA" -X stream -R -w
         exec postgres -c listen_addresses='*'"""],
        env={**stack.env, "PGPASSWORD": secret}, capture=True)
    try:
        port = run(["docker", "port", name, "5432/tcp"], capture=True).rsplit(":", 1)[1]
        admin = urlsplit(migration)._replace(netloc=urlsplit(migration).netloc.rsplit(":", 1)[0] + ":" + port).geturl()
        admin_env = connection(admin)

        def ready():
            try:
                return sql(admin_env, "SELECT pg_is_in_recovery()") == "t"
            except RuntimeError:
                return False

        wait_for("physical Query standby", ready)
        dsn = f"postgres://query_reader:{reader}@127.0.0.1:{port}/mealflow_order_query?sslmode=disable"
        require(sql(connection(dsn), "SHOW transaction_read_only") == "on", "standby session can write")
        yield dsn, admin_env
    finally:
        run(["docker", "stop", name], capture=True)


def cutover(stack, migration, env, command, query, customer, other, order):
    with physical_standby(stack, migration) as (dsn, standby_admin):
        return verify_routes(stack, migration, {**env, "ORDER_QUERY_STANDBY_DATABASE_URL": dsn},
                             standby_admin, command, query, customer, other, order)


def verify_routes(stack, migration, env, standby_admin, command, query, customer, other, order):
    history = order + "/history"
    command_url = "http://" + stack.addresses["order-service"]
    publication = "/internal/order-query/publication"
    require(status(command_url, publication, customer)[0] == 401, "public JWT opened publication probe")
    env.update(ORDER_QUERY_COMMAND_URL=command_url, ORDER_QUERY_SERVICE_TOKEN=command["ORDER_QUERY_SERVICE_TOKEN"])
    stack.stop_process(MODULE)
    stack.start_process(MODULE, env, command=[])
    wait_for("freshness-enabled Query readiness", lambda: stack.ready(MODULE))
    wait_for("fresh Query", lambda: status(query, history, customer) == (200, "true"))
    def source(name):
        return status(query, history, customer, header="X-Order-Query-Source") == (200, name)

    wait_for("Query standby read", lambda: source("standby"))
    sql(standby_admin, "SELECT pg_wal_replay_pause()")
    try:
        wait_for("Query primary fallback", lambda: source("primary"))
    finally:
        sql(standby_admin, "SELECT pg_wal_replay_resume()")
    wait_for("Query standby caught up", lambda: source("standby"))
    gateway = stack.gateway_runtime()
    gateway["GATEWAY_ORDER_QUERY_URL"] = query
    stack.stop_process("api-gateway")
    stack.start_process("api-gateway", gateway, command=[])
    wait_for("canary Gateway", lambda: stack.ready("api-gateway"))
    require(request(stack.base, "GET", history, token=customer) ==
            request(query, "GET", history, token=customer), "canary history differs")
    request(stack.base, "GET", history, token=other, expected=(404,))

    second = MODULE + "-second"
    stack.addresses[second] = "127.0.0.1:" + str(reserve_ports(1)[0])
    (stack.directory / second).symlink_to(stack.directory / MODULE)
    stack.start_process(second, {**env, "ORDER_QUERY_HTTP_ADDR": stack.addresses[second]}, command=[])
    wait_for("second Query readiness", lambda: stack.ready(second))
    second_url = "http://" + stack.addresses[second]
    wait_for("second Query proof", lambda: status(second_url, history, customer) == (200, "true"))
    stack.stop_process(second)

    projection = stack.processes[MODULE]
    projection.send_signal(signal.SIGSTOP)
    try:
        _, current = request(stack.base, "GET", order, token=customer)
        _, cancelled = request(stack.base, "POST", order + "/cancel", token=customer)
        version = cancelled["version"]
        minimum = f"{history}?orderId={current['orderId']}&minVersion={version}"
        _, reply = request(stack.base, "GET", minimum, token=customer)
        require(reply["history"][-1]["version"] == version, "fallback lost cancellation")
        wait_for("Command outbox drained", lambda: status(command_url, publication, env["ORDER_QUERY_SERVICE_TOKEN"])[0] == 204)
    finally:
        projection.send_signal(signal.SIGCONT)
    wait_for("Query caught up to cancellation", lambda: status(query, minimum, customer) == (200, "true"))
    require(request(query, "GET", minimum, token=customer)[1]["history"][-1]["version"] == version,
            "Query lost cancellation")
    stack.stop_process(MODULE)
    request(stack.base, "GET", history, token=customer)
    stack.stop_process("api-gateway")
    stack.start_process("api-gateway", stack.gateway_runtime(), command=[])
    wait_for("Gateway routing rollback", lambda: stack.ready("api-gateway"))
    require(request(stack.base, "GET", history, token=customer)[1]["history"][-1]["version"] == version,
            "rollback lost cancellation")
    require(sql(connection(migration), "SELECT count(*) FROM order_view_diagnostics") == "0",
            "unexpected Query diagnostics")
    return {"acceptance": "X08-AC1", "queryReplicas": 2, "cancellationVersion": version,
            "standbyReplay": True, "routeRollback": True, "foreignHistory": 404}


def main():
    stack = ReadStack()
    failed = True
    try:
        stack.start()
        report = verify(stack, cutover)
        failed = False
    finally:
        stack.close(failed)
    print(json.dumps(report))


if __name__ == "__main__":
    main()
