"""Run the K01 images in an isolated local Compose project."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import sys

from demo_local import LocalStack, MODULES, ROOT, STATEFUL, pool_settings, run
from demo_workflow import DemoError, require, wait_for


def compose_apps(tag, port, directory):
    keys = Path(directory) / "keys"
    apps = {}
    for module in MODULES:
        app = apps[module] = {
            "image": f"mealflow/{module}:{tag}", "profiles": ["apps"],
            "pull_policy": "never", "stop_grace_period": "25s",
            "cpus": 1, "mem_limit": "256m",
            "environment": {}, "volumes": [],
        }
        env = app["environment"]
        if module == "api-gateway":
            app["ports"] = [f"127.0.0.1:{port}:8080"]
            env["GATEWAY_HTTP_ADDR"] = "0.0.0.0:8080"
            env["GATEWAY_JWT_PUBLIC_KEY_FILE"] = "/jwt/public.pem"
            for name in STATEFUL:
                if name != "payment":
                    env[f"GATEWAY_{name.upper()}_URL"] = f"http://{name}-service:8080"
            app["depends_on"] = {name + "-service": {"condition": "service_started"} for name in STATEFUL}
        else:
            name = module.removesuffix("-service")
            prefix = name.upper()
            env.update(pool_settings(prefix))
            app["depends_on"] = {dependency: {"condition": "service_healthy"}
                                 for dependency in (name + "-db", "kafka")}
            env[f"{prefix}_HTTP_ADDR"] = "0.0.0.0:8080"
            env[f"{prefix}_KAFKA_BROKERS"] = "kafka:29092"
            env[f"{prefix}_DATABASE_URL"] = (
                f"postgres://${{{prefix}_DB_USER}}:${{{prefix}_DB_PASSWORD}}@{name}-db:5432/"
                f"${{{prefix}_DB_NAME}}?sslmode=disable")
            if name == "user":
                env["USER_JWT_PRIVATE_KEY_FILE"] = "/jwt/private.pem"
                app["volumes"].append(f"{keys}/user-private.pem:/jwt/private.pem:ro")
            elif name in ("order", "restaurant", "delivery", "notification"):
                env[f"{prefix}_JWT_PUBLIC_KEY_FILE"] = "/jwt/public.pem"
            if name == "order":
                for peer in ("restaurant", "delivery", "payment"):
                    env[f"ORDER_{peer.upper()}_URL"] = f"http://{peer}-service:8080"
            if name == "delivery":
                env["DELIVERY_ORDER_URL"] = "http://order-service:8080"
                for kind, source in (
                    ("ROUTE", ROOT / "delivery-service/cmd/delivery-service/route-fixture-v1.json"),
                    ("DRIVER", ROOT / "scripts/fixtures/demo-drivers-v1.json"),
                ):
                    target = "/fixtures/" + source.name
                    env[f"DELIVERY_{kind}_FIXTURE_FILE"] = target
                    app["volumes"].append(f"{source}:{target}:ro")
            if name == "search":
                app["depends_on"]["elasticsearch"] = {"condition": "service_healthy"}
                env["SEARCH_ELASTICSEARCH_URL"] = "http://elasticsearch:9200"
            for token, owners in (
                ("RESTAURANT_ORDER_SERVICE_TOKEN", ("restaurant", "order")),
                ("DELIVERY_ORDER_SERVICE_TOKEN", ("delivery", "order")),
                ("PAYMENT_ORDER_SERVICE_TOKEN", ("payment", "order")),
                ("ORDER_DELIVERY_SERVICE_TOKEN", ("order", "delivery")),
            ):
                if name in owners:
                    env[token] = "${" + token + ":?Missing service token}"
        if "/jwt/public.pem" in env.values():
            app["volumes"].append(f"{keys}/user-public.pem:/jwt/public.pem:ro")
    return apps


class ComposeStack(LocalStack):
    def __init__(self, directory, demo=False):
        super().__init__(directory)
        self.tag = os.getenv("MEALFLOW_IMAGE_TAG", "dev")
        self.compose_env.update(self.tokens)
        self.apps = compose_apps(self.tag, self.base.rsplit(":", 1)[1], self.directory)
        if demo:
            self.apps["api-gateway"]["environment"]["GATEWAY_TRAFFIC_CONFIG"] = (
                self.gateway_runtime()["GATEWAY_TRAFFIC_CONFIG"])
        self.overlay = self.directory / "apps.json"
        limits = {name + "-db": {"cpus": 1, "mem_limit": "256m"} for name in STATEFUL}
        limits.update({"kafka": {"cpus": 2, "mem_limit": "768m"},
                       "elasticsearch": {"cpus": 2, "mem_limit": "1g"}})
        self.overlay.write_text(json.dumps({"services": {**limits, **self.apps}}))
        self.compose.extend(["-f", self.overlay, "--profile", "apps", "--profile", "postgres",
                             "--profile", "kafka", "--profile", "elasticsearch"])

    def docker(self, *args, **kwargs):
        return run([*self.compose, *args], env=self.compose_env, **kwargs)

    def cli(self, name, *args, variables=None):
        env = {**self.compose_env, **(variables or {})}
        flags = [value for key in variables or {} for value in ("-e", key)]
        return run([*self.compose, "run", "--rm", "--no-deps", "-T", *flags,
                    name + "-service", *args], env=env, capture=True, timeout=90)

    def start(self):
        # Start only infrastructure until migrations and fixtures are ready.
        self.start_infrastructure()
        for key in (self.directory / "keys").glob("*.pem"):
            key.chmod(0o444)
        for name in STATEFUL:
            url = self.dsn(name, admin=True).replace(
                "127.0.0.1:" + self.config[name.upper() + "_DB_PORT"], name + "-db:5432")
            self.cli(name, "migrate", variables={name.upper() + "_MIGRATION_DATABASE_URL": url})
        self.cli("user", "seed-invitations", variables={
            f"USER_{role}_INVITATION_TOKEN": token for role, token in self.invitations.items()})
        self.cli("restaurant", "seed-catalog")
        self.cli("delivery", "seed-drivers")
        self.docker("up", "-d", "--no-deps", *MODULES, timeout=180)
        self.check()
        print(f"Gateway {self.base} ({self.project})", file=sys.stderr)

    def check(self):
        # The scratch images have no shell. Probe from the existing Elasticsearch container.
        def ready():
            try:
                self.docker("exec", "-T", "elasticsearch", "curl", "--max-time", "2",
                            "-fsS", *[f"http://{module}:8080/readyz" for module in MODULES], capture=True)
                return True
            except DemoError:
                return False
        wait_for("eight application readiness endpoints", ready, timeout=120)
        counts = {}
        for service, table, expected in (("user", "account_invitations", 4),
                                         ("delivery", "drivers", 2),
                                         ("restaurant", "restaurants", 2)):
            counts[table] = int(self.query(service, f"SELECT count(*) FROM {table}"))
            require(counts[table] == expected, f"unexpected {table} fixture count")
        return counts

    def archive(self, order_id):
        return json.loads(self.docker("exec", "-T", "order-service", "/service", "archive",
                                      "order", order_id, "1000", capture=True)) or []

    def stop(self):
        self.docker("stop", "--timeout", "25", *MODULES)
        self.docker("stop", "--timeout", "30")
        for module in MODULES:
            container = self.docker("ps", "-aq", module, capture=True)
            status = run(["docker", "inspect", "-f", "{{.State.ExitCode}}", container], capture=True)
            require(status == "0", f"{module} did not stop gracefully")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=("start", "check", "stop"))
    args = parser.parse_args()
    directory = Path(os.getenv("MEALFLOW_STACK_DIR", ROOT / ".local/stack")).resolve()
    if args.action == "start":
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    require(directory.is_dir() and not directory.stat().st_mode & 0o077, "require private stack directory")
    require(args.action == "start" or (directory / "stack.json").is_file(), "stack has not been started")
    stack = ComposeStack(directory)
    if args.action == "start":
        stack.start()
    elif args.action == "check":
        print(json.dumps({"gateway": stack.base, "seeds": stack.check()}))
    else:
        stack.stop()


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        sys.exit(f"Local stack failed: {exc}")
