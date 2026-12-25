"""Run X07 shadow backfill, overlap replay, and owner parity on a disposable stack."""
from concurrent.futures import ThreadPoolExecutor
import json
import secrets
import subprocess
from urllib.parse import quote, urlsplit

from demo_local import ROOT, LocalStack, reserve_ports, run
from demo_workflow import register_accounts, request, require, wait_for
from maintenance import connection
from verify_maintenance import sql as query_sql

MODULE = "order-query-service"


def verify(stack, cutover=None):
    tokens, _ = register_accounts(stack)
    customer = tokens["customer"]
    _, existing = request(stack.base, "POST", "/orders", token=customer, body={}, expected=(201,))
    order_path = "/orders/" + existing["orderId"]
    command = stack.runtime("order")

    binary = stack.directory / MODULE
    run(["go", "build", "-o", binary, "./cmd/order-query-service"],
        cwd=ROOT / MODULE, env={**stack.env, "GOWORK": "off"})
    password = secrets.token_urlsafe(24)
    primary = stack.dsn("order", admin=True)
    peer = urlsplit(primary)
    query_sql(connection(primary), "CREATE ROLE query_runtime LOGIN PASSWORD '" + password + "';\n"
                                  "CREATE DATABASE mealflow_order_query;")
    migration = peer._replace(path="/mealflow_order_query").geturl()
    dsn = f"postgres://query_runtime:{password}@{peer.hostname}:{peer.port}/mealflow_order_query?sslmode=disable"
    address = f"127.0.0.1:{reserve_ports(1)[0]}"
    query = "http://" + address
    stack.addresses[MODULE] = address
    env = {**stack.env, "ORDER_QUERY_DATABASE_URL": dsn, "ORDER_QUERY_HTTP_ADDR": address,
           "ORDER_QUERY_KAFKA_BROKERS": command["ORDER_KAFKA_BROKERS"],
           "ORDER_QUERY_JWT_PUBLIC_KEY_FILE": command["ORDER_JWT_PUBLIC_KEY_FILE"]}
    run([binary, "migrate"], env={**env, "ORDER_QUERY_MIGRATION_URL": migration})
    query_sql(connection(migration), """
        REVOKE CONNECT ON DATABASE mealflow_order_query FROM PUBLIC;
        GRANT CONNECT, TEMP ON DATABASE mealflow_order_query TO query_runtime;
        GRANT USAGE ON SCHEMA public TO query_runtime;
        GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO query_runtime;
    """)
    stack.start_process(MODULE, env, command=[])
    wait_for("compatible Query readiness", lambda: stack.ready(MODULE))
    stack.stop_process(MODULE)

    stack.stop_process("order-service")
    command["ORDER_DATABASE_URL"] += "&options=" + quote("-c mealflow.publish_order_views=on")
    if cutover:
        command["ORDER_QUERY_SERVICE_TOKEN"] = secrets.token_urlsafe(32)
    stack.start_process("order-service", command)
    wait_for("publishing Command readiness", lambda: stack.ready("order-service"))

    boundary = stack.directory / "order-query-boundary"
    offsets = run([*stack.compose, "exec", "-T", "kafka",
                   "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "127.0.0.1:29092",
                   "--topic", "mealflow.order.events.v1", "--time", "latest"],
                  env=stack.compose_env, capture=True)
    require(offsets, "empty Kafka snapshot boundary")
    boundary.write_text(offsets + "\n")

    sql = (ROOT / "scripts/order-view-export.sql").read_text()

    def edit(version, note):
        _, result = request(stack.base, "PATCH", order_path, token=customer,
                            body={"expectedVersion": version, "restaurantNote": note})
        return result

    with ThreadPoolExecutor(max_workers=1) as writer:
        pending = writer.submit(edit, existing["version"], "synthetic overlap")
        snapshot = stack.query("order", sql)
        edited = pending.result()
    require(snapshot, "Command snapshot missing history")
    for _ in range(2):
        run([binary, "import"], env=env, input_text=snapshot + "\n")

    env["ORDER_QUERY_START_OFFSETS_FILE"] = str(boundary)
    stack.start_process(MODULE, env, command=[])
    wait_for("Query replay readiness", lambda: stack.ready(MODULE))
    edit(edited["version"], "synthetic after backfill")
    _, newest = request(stack.base, "POST", "/orders", token=customer, body={}, expected=(201,))
    require(newest["version"] == 1, "new draft did not start at version one")
    final_snapshot = stack.query("order", sql) + "\n"

    def equal():
        return subprocess.run([binary, "verify"], env=env, input=final_snapshot, text=True,
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                              timeout=15, check=False).returncode == 0

    wait_for("zero shadow history and summary differences", equal)
    stack.stop_process(MODULE)
    stack.start_process(MODULE, env, command=[])
    wait_for("restarted Query readiness", lambda: stack.ready(MODULE))
    require(equal(), "shadow parity lost after restart")
    history_path = order_path + "/history"
    require(request(query, "GET", history_path, token=customer) ==
            request(stack.base, "GET", history_path, token=customer), "owner history differs")
    path = "/orders?limit=1"
    while True:
        _, command_page = request(stack.base, "GET", path, token=customer)
        _, query_page = request(query, "GET", path, token=customer)
        require(query_page == command_page, "owner page differs")
        cursor = command_page.get("nextCursor")
        if not cursor:
            break
        path = "/orders?limit=1&cursor=" + quote(cursor)

    password = secrets.token_urlsafe(24)
    other = {"email": "shadow-other@demo.example.test", "password": password}
    request(stack.base, "POST", "/auth/register", body=other, expected=(201,))
    _, login = request(stack.base, "POST", "/auth/login", body=other)
    request(query, "GET", history_path, token=login["accessToken"], expected=(404,))
    require(request(query, "GET", "/orders", token=login["accessToken"])[1]["orders"] == [],
            "shadow list exposed another customer")
    if cutover:
        return cutover(stack, migration, env, command, query, customer, login["accessToken"], order_path)
    return {"acceptance": "X07-AC1", "historyRows": len(final_snapshot.splitlines()),
            "boundary": offsets.splitlines(), "differences": 0}


def main():
    stack = LocalStack()
    failed = True
    try:
        stack.start()
        evidence = verify(stack)
        failed = False
    finally:
        stack.close(failed)
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
