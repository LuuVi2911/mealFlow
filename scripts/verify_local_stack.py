"""K05-AC1 exercises both delivery timelines and verifies durable restart state."""
import json
from pathlib import Path
import tempfile

from demo_local import MODULES, STATEFUL, run
from demo_workflow import require, run_success, sql_id, verify_archive
from local_stack import ComposeStack


def inventory(stack):
    services = [*MODULES, *(name + "-db" for name in STATEFUL), "kafka", "elasticsearch"]
    containers = stack.docker("ps", "-q", *services, capture=True).splitlines()
    require(len(containers) == len(services), "missing running containers")
    info = json.loads(run(["docker", "inspect", *containers], capture=True))
    images = {}
    for item in info:
        config = item["HostConfig"]
        name = item["Config"]["Labels"]["com.docker.compose.service"]
        images[name] = {"image": item["Image"], "cpu": config["NanoCpus"], "memory": config["Memory"]}
    databases = {}
    for name in STATEFUL:
        databases[name] = json.loads(stack.query(name, """
            SELECT json_build_object('schema', (SELECT version FROM schema_migrations),
                'maxConnections', current_setting('max_connections'),
                'sharedBuffers', current_setting('shared_buffers'),
                'version', current_setting('server_version'),
                'connections', (SELECT count(*) FROM pg_stat_activity
                    WHERE datname=current_database() AND usename=current_user AND pid<>pg_backend_pid()));
        """))
    require(all(row["cpu"] and row["memory"] for row in images.values()), "missing resource limit")
    return {"images": images, "databases": databases, "seeds": stack.check(),
            "fixture": "demo-drivers-v1", "poolCaps": {"user": "pgx default", "other": 8, "orderArchive": 2}}


def verify(stack):
    stack.start()
    baseline = inventory(stack)
    stack.query("restaurant", (Path(__file__).parent / "fixtures/demo-opening-hours.sql").read_text())
    demo = ComposeStack(stack.directory, demo=True)
    demo.docker("up", "-d", "--no-deps", "api-gateway")
    demo.check()
    orders = run_success(demo)
    require(len(orders) == 2, "missing delivery timelines")
    demo.stop()
    stack = ComposeStack(stack.directory)
    stack.start()
    require(stack.query("user", "SELECT count(*) FROM account_invitations WHERE consumed_at IS NOT NULL") == "3",
            "invitation consumption changed")
    for order in orders:
        key = sql_id(order["orderId"])
        require(stack.query("order", f"SELECT count(*) FROM orders WHERE id={key} AND status='DELIVERED'") == "1",
                "delivered order lost on restart")
        verify_archive(stack, order["orderId"], order["correlationId"], order["finalVersion"])
    stack.stop()
    volumes = stack.docker("config", "--volumes", capture=True).splitlines()
    require(len(volumes) == 9, "missing persistent volume definitions")
    for volume in volumes:
        run(["docker", "volume", "inspect", stack.project + "_" + volume], capture=True)
    return {"acceptance": "K05-AC1", "revision": run(["git", "rev-parse", "HEAD"], capture=True),
            "demoTraffic": json.loads(demo.gateway_runtime()["GATEWAY_TRAFFIC_CONFIG"]),
            "baseline": baseline, "orders": orders, "restart": "passed", "volumesPreserved": len(volumes)}


def main():
    stack = ComposeStack(Path(tempfile.mkdtemp(prefix="mealflow-k05-")))
    print(f"Disposable project {stack.project} in {stack.directory}", flush=True)
    try:
        evidence = verify(stack)
    finally:
        stack.close(True)
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
