"""Disposable host-run infrastructure for the real MealFlow system demo."""
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import uuid

from demo_workflow import DemoError, wait_for, run_success

ROOT = Path(__file__).resolve().parents[1]
STATEFUL = ("user", "order", "payment", "restaurant", "delivery", "notification", "search")
MODULES = tuple(f"{name}-service" for name in STATEFUL) + ("api-gateway",)
PREFIXES = tuple(name.upper() + "_" for name in STATEFUL) + ("GATEWAY_", "COMPOSE_", "MEALFLOW_")
INVITATIONS = ("OWNER", "OWNER_2", "DRIVER_A", "DRIVER_B")


def private_environment():
    return {
        key: value for key, value in os.environ.items()
        if not key.startswith(PREFIXES) and key not in ("KAFKA_PORT", "KAFKA_UI_PORT", "ELASTICSEARCH_PORT")
    }


def pool_settings(prefix):
    keys = (prefix + "_PEAK_PROCESSES", prefix + "_JOB_CONNECTIONS")
    return {key: os.environ[key] for key in keys if key in os.environ}


def jwt_key_environment(env):
    # macOS's system LibreSSL may not provide Ed25519 key generation.
    candidates = [
        shutil.which("openssl", path=env.get("PATH")),
        "/opt/homebrew/opt/openssl@3/bin/openssl",
        "/usr/local/opt/openssl@3/bin/openssl",
    ]
    for candidate in candidates:
        if not candidate or not Path(candidate).is_file():
            continue
        version = subprocess.run([candidate, "version"], capture_output=True, text=True, timeout=5)
        if version.returncode == 0 and version.stdout.startswith(("OpenSSL 3.", "OpenSSL 1.1.1")):
            return {**env, "PATH": str(Path(candidate).parent) + os.pathsep + env.get("PATH", "")}
    raise DemoError("OpenSSL with Ed25519 support is required for the synthetic JWT keys")


def reserve_ports(count):
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()


def run(args, *, env=None, cwd=ROOT, capture=False, input_text=None, timeout=300):
    result = subprocess.run(
        [str(arg) for arg in args], cwd=cwd, env=env, input=input_text,
        text=True, stdout=subprocess.PIPE if capture else sys.stderr,
        stderr=sys.stderr, timeout=timeout, check=False,
    )
    if result.returncode:
        # Arguments may refer to a private fixture; report the executable only.
        raise DemoError(f"{Path(str(args[0])).name} exited with {result.returncode}")
    return result.stdout.strip() if capture else ""


class LocalStack:
    def __init__(self, directory=None):
        self.directory = directory or Path(tempfile.mkdtemp(prefix="mealflow-e01-"))
        self.project = "mealflow-e01-" + uuid.uuid4().hex[:10]
        self.env = private_environment()
        self.processes = {}
        self.logs = {}
        self.compose_started = False
        ports = iter(reserve_ports(len(STATEFUL) + len(MODULES) + 2))
        self.config = {}
        for name in STATEFUL:
            prefix = name.upper()
            self.config.update({
                f"{prefix}_DB_NAME": f"mealflow_{name}",
                f"{prefix}_DB_PORT": str(next(ports)),
                f"{prefix}_DB_ADMIN_USER": f"{name}_admin",
                f"{prefix}_DB_ADMIN_PASSWORD": secrets.token_hex(24),
                f"{prefix}_DB_USER": f"{name}_runtime",
                f"{prefix}_DB_PASSWORD": secrets.token_hex(24),
            })
        self.config["KAFKA_PORT"] = str(next(ports))
        self.config["ELASTICSEARCH_PORT"] = str(next(ports))
        self.addresses = {module: f"127.0.0.1:{next(ports)}" for module in MODULES}
        self.base = "http://" + self.addresses["api-gateway"]
        self.invitations = {role: secrets.token_hex(32) for role in INVITATIONS}
        self.tokens = {name: secrets.token_hex(32) for name in (
            "RESTAURANT_ORDER_SERVICE_TOKEN", "DELIVERY_ORDER_SERVICE_TOKEN",
            "PAYMENT_ORDER_SERVICE_TOKEN", "ORDER_DELIVERY_SERVICE_TOKEN",
        )}
        self.env_file = self.directory / "fixture.env"
        if directory is not None:
            state = directory / "stack.json"
            if state.exists():
                saved = json.loads(state.read_text())
                self.project = saved["project"]
                self.config = saved["config"]
                self.addresses = saved["addresses"]
                self.invitations = saved["invitations"]
                self.tokens = saved["tokens"]
                self.base = "http://" + self.addresses["api-gateway"]
            else:
                with open(state, "x", opener=lambda path, flags: os.open(path, flags, 0o600)) as output:
                    json.dump(dict(project=self.project, config=self.config, addresses=self.addresses,
                                   invitations=self.invitations, tokens=self.tokens), output)
        self.env_file.write_text("".join(f"{key}={value}\n" for key, value in self.config.items()))
        self.env_file.chmod(0o600)
        self.compose_env = {
            **self.env, "COMPOSE_PROJECT_NAME": self.project,
            "MEALFLOW_ENV_FILE": str(self.env_file),
        }
        override = self.directory / "compose.override.yaml"
        override.write_text("""services:
  elasticsearch:
    environment:
      node.roles: master,data,ingest
      xpack.watcher.enabled: "false"
      ES_JAVA_OPTS: -Xms512m -Xmx512m -XX:ActiveProcessorCount=2
""")
        self.compose = [
            "docker", "compose", "-p", self.project, "--env-file", self.env_file,
            "-f", ROOT / "compose.yaml", "-f", override,
        ]

    def dsn(self, name, admin=False):
        prefix = name.upper()
        c = self.config
        user = c[prefix + ("_DB_ADMIN_USER" if admin else "_DB_USER")]
        password = c[prefix + ("_DB_ADMIN_PASSWORD" if admin else "_DB_PASSWORD")]
        return (
            f"postgres://{user}:{password}@127.0.0.1:{c[prefix + '_DB_PORT']}/"
            f"{c[prefix + '_DB_NAME']}?sslmode=disable"
        )

    def runtime(self, name):
        prefix = name.upper()
        env = {
            **self.env, **pool_settings(prefix), f"{prefix}_DATABASE_URL": self.dsn(name),
            f"{prefix}_HTTP_ADDR": self.addresses[f"{name}-service"],
            f"{prefix}_KAFKA_BROKERS": "127.0.0.1:" + self.config["KAFKA_PORT"],
        }
        keys = self.directory / "keys"
        if name == "user":
            env["USER_JWT_PRIVATE_KEY_FILE"] = str(keys / "user-private.pem")
        if name in ("order", "restaurant", "delivery", "notification"):
            env[f"{prefix}_JWT_PUBLIC_KEY_FILE"] = str(keys / "user-public.pem")
        if name == "order":
            env.update(self.tokens)
            for service in ("restaurant", "delivery", "payment"):
                env[f"ORDER_{service.upper()}_URL"] = "http://" + self.addresses[f"{service}-service"]
        if name == "restaurant":
            env["RESTAURANT_ORDER_SERVICE_TOKEN"] = self.tokens["RESTAURANT_ORDER_SERVICE_TOKEN"]
        if name == "delivery":
            env["DELIVERY_ORDER_SERVICE_TOKEN"] = self.tokens["DELIVERY_ORDER_SERVICE_TOKEN"]
            env["ORDER_DELIVERY_SERVICE_TOKEN"] = self.tokens["ORDER_DELIVERY_SERVICE_TOKEN"]
            env["DELIVERY_ORDER_URL"] = "http://" + self.addresses["order-service"]
        if name == "payment":
            env["PAYMENT_ORDER_SERVICE_TOKEN"] = self.tokens["PAYMENT_ORDER_SERVICE_TOKEN"]
        if name == "search":
            env["SEARCH_ELASTICSEARCH_URL"] = "http://127.0.0.1:" + self.config["ELASTICSEARCH_PORT"]
        return env

    def start(self):
        for module in MODULES:
            print(f"Building {module}", file=sys.stderr)
            run(["go", "build", "-o", self.directory / module, f"./cmd/{module}"],
                env={**self.env, "GOWORK": "off"}, cwd=ROOT / module)
        self.start_infrastructure()
        for name in STATEFUL:
            env = {**self.env, name.upper() + "_MIGRATION_DATABASE_URL": self.dsn(name, admin=True)}
            run([self.directory / f"{name}-service", "migrate"], env=env)
        self.seed()
        for name in STATEFUL:
            self.start_process(f"{name}-service", self.runtime(name))
        gateway_env = self.gateway_runtime()
        self.start_process("api-gateway", gateway_env, command=[])
        for module in MODULES:
            wait_for(f"{module} readiness", lambda module=module: self.ready(module), timeout=60)

    def start_infrastructure(self):
        run([ROOT / "scripts/generate-local-jwt-keys.sh"],
            env={**jwt_key_environment(self.env), "MEALFLOW_JWT_KEY_DIR": str(self.directory / "keys")})
        run([*self.compose, "config", "--quiet"], env=self.compose_env)
        self.compose_started = True
        run([*self.compose, "--profile", "postgres", "--profile", "kafka",
             "--profile", "elasticsearch", "up", "-d", "--wait", "--wait-timeout", "300",
             *[name + "-db" for name in STATEFUL], "kafka", "elasticsearch"],
            env=self.compose_env, timeout=360)
        run([ROOT / "scripts/bootstrap-local-db.sh"], env=self.compose_env)
        run([ROOT / "scripts/bootstrap-archive-topics.sh"], env=self.compose_env)

    def seed(self):
        run([self.directory / "user-service", "seed-invitations"], env={
            **self.runtime("user"),
            **{f"USER_{role}_INVITATION_TOKEN": token for role, token in self.invitations.items()},
        })
        run([self.directory / "restaurant-service", "seed-catalog"], env=self.runtime("restaurant"))
        self.query("restaurant", (ROOT / "scripts/fixtures/demo-opening-hours.sql").read_text())
        run([self.directory / "delivery-service", "seed-drivers"], env={
            **self.runtime("delivery"),
            "DELIVERY_DRIVER_FIXTURE_FILE": str(ROOT / "scripts/fixtures/demo-drivers-v1.json"),
        })

    def gateway_runtime(self):
        return {
            **self.env, "GATEWAY_HTTP_ADDR": self.addresses["api-gateway"],
            "GATEWAY_JWT_PUBLIC_KEY_FILE": str(self.directory / "keys/user-public.pem"),
            "GATEWAY_TRAFFIC_CONFIG": json.dumps({
                bucket: {"PerMinute": 1200, "Burst": 200}
                for bucket in ("Auth", "Public", "Checkout", "Commands", "Stream", "ProtectedIP", "Other")
            }),
            **{f"GATEWAY_{name.upper()}_URL": "http://" + self.addresses[f"{name}-service"]
               for name in STATEFUL if name != "payment"},
        }

    def start_broker_only(self):
        run([*self.compose, "config", "--quiet"], env=self.compose_env)
        self.compose_started = True
        run([*self.compose, "up", "-d", "--wait", "--wait-timeout", "180", "kafka"],
            env=self.compose_env, timeout=240)
        run([ROOT / "scripts/bootstrap-user-topic.sh"], env=self.compose_env)

    def set_broker_paused(self, paused):
        action = "pause" if paused else "unpause"
        run([*self.compose, action, "kafka"], env=self.compose_env, timeout=30)

    def stop_process(self, module, crash=False):
        process = self.processes[module]
        require_running = process.poll() is None
        if not require_running:
            raise DemoError(f"{module} already stopped")
        if crash:
            process.kill()
        else:
            process.terminate()
        try:
            code = process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise DemoError(f"{module} failed graceful shutdown")
        del self.processes[module]
        self.logs.pop(module).close()
        if not crash and code != 0:
            raise DemoError(f"{module} exited with {code}")

    def restart(self, name):
        module = f"{name}-service"
        self.start_process(module, self.runtime(name))
        wait_for(f"{module} restart", lambda: self.ready(module), timeout=60)

    def start_process(self, module, env, command=None):
        log = (self.directory / f"{module}.log").open("a+")
        self.logs[module] = log
        args = ["serve"] if command is None else command
        self.processes[module] = subprocess.Popen(
            [self.directory / module, *args], env=env, stdout=log, stderr=log,
        )

    def ready(self, module):
        import urllib.request
        import urllib.error
        if self.processes[module].poll() is not None:
            raise DemoError(f"{module} exited before readiness")
        try:
            with urllib.request.urlopen("http://" + self.addresses[module] + "/readyz", timeout=1) as response:
                return response.status == 204
        except (OSError, urllib.error.URLError):
            return False

    def query(self, service, sql):
        return run([
            *self.compose, "exec", "-T", f"{service}-db", "sh", "-eu", "-c",
            'export PGPASSWORD="$MEALFLOW_DB_PASSWORD"; exec psql -X -h 127.0.0.1 '
            '-U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -Atq',
        ], env=self.compose_env, capture=True, input_text=sql, timeout=30)

    def archive(self, order_id):
        output = run([self.directory / "order-service", "archive", "order", order_id, "1000"],
                     env=self.runtime("order"), capture=True, timeout=20)
        return json.loads(output) or []

    def close(self, failed):
        errors = []
        for process in reversed(tuple(self.processes.values())):
            if process.poll() is None:
                process.terminate()
        for module, process in self.processes.items():
            try:
                code = process.wait(timeout=20)
                if code != 0:
                    errors.append(f"{module} exit {code}")
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                errors.append(f"{module} failed graceful shutdown")
        for module, log in self.logs.items():
            if failed or errors:
                log.seek(0)
                print(f"{module} recent log:", file=sys.stderr)
                print("".join(log.readlines()[-8:]), file=sys.stderr)
            log.close()
        if self.compose_started:
            try:
                # The project was created with a fresh generated name solely for this demo.
                run([*self.compose, "--profile", "*", "down", "--volumes", "--remove-orphans"],
                    env=self.compose_env, timeout=120)
                for listing in (["ps", "-aq"], ["volume", "ls", "-q"], ["network", "ls", "-q"]):
                    remaining = run(["docker", *listing, "--filter",
                                     f"label=com.docker.compose.project={self.project}"],
                                    env=self.compose_env, capture=True, timeout=15)
                    if remaining:
                        raise DemoError(f"disposable resources still present for {self.project}")
            except (DemoError, subprocess.TimeoutExpired) as exc:
                errors.append(str(exc))
        if errors:
            print(f"Cleanup errors: {'; '.join(errors)}; fixture directory retained at {self.directory}", file=sys.stderr)
            if not failed:
                raise DemoError("; ".join(errors))
        else:
            shutil.rmtree(self.directory)


def main():
    stack = LocalStack()
    failed = True
    try:
        stack.start()
        evidence = run_success(stack)
        failed = False
    finally:
        stack.close(failed)
    print(json.dumps({"acceptance": "E01-AC1", "orders": evidence}, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"E01 failed: {exc}", file=sys.stderr)
        sys.exit(1)
