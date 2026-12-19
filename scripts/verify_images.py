"""Build all service images and verify runtime configuration and graceful shutdown."""
import json
import os
import secrets
import subprocess
import sys
import urllib.error

from demo_local import LocalStack, MODULES, ROOT, jwt_key_environment, run
from demo_workflow import DemoError, request, require, sql_id, wait_for


def main():
    tag = os.environ.get("MEALFLOW_IMAGE_TAG", "dev")
    run([ROOT / "scripts/build-images.sh"], timeout=3600)
    images = {}
    for module in MODULES:
        image = f"mealflow/{module}:{tag}"
        metadata = json.loads(run(["docker", "image", "inspect", image], capture=True))[0]
        config = metadata["Config"]
        require(config["User"] == "65532:65532" and config["Entrypoint"] == ["/service"],
                f"{module} image runtime identity or entrypoint mismatch")
        require(config["StopSignal"] == "SIGTERM" and
                all(value.startswith("PATH=") for value in config.get("Env", [])),
                f"{module} image has unexpected baked configuration")
        require(len(metadata["RootFS"]["Layers"]) == 2, f"{module} image contains unexpected layers")
        images[module] = metadata["Id"]
    require(len(set(images.values())) == len(MODULES), "service images are not independent")

    stack = LocalStack()
    containers = []
    failed = True
    network = stack.project + "_default"
    keys = stack.directory / "keys"

    def docker(*args, capture=False, env=None):
        return run(["docker", *args], capture=capture, env=env, timeout=120)

    def user_dsn(admin=False):
        return stack.dsn("user", admin=admin).replace(
            f"127.0.0.1:{stack.config['USER_DB_PORT']}", "user-db:5432")

    def launch(module, env, port, key_file, command=()):
        name = f"{stack.project}-{module}"
        containers.append(name)
        mapping = [arg for key in env for arg in ("-e", key)]
        docker("run", "-d", "--name", name, "--network", network, "--network-alias", module,
               "-p", f"127.0.0.1:{port}:8080", *mapping,
               "--mount", f"type=bind,src={keys / key_file},dst=/key.pem,readonly",
               f"mealflow/{module}:{tag}", *command, env={**stack.env, **env})
        return name

    def healthy(base):
        try:
            return all(request(base, "GET", path, expected=(204, 503))[0] == 204
                       for path in ("/healthz", "/readyz"))
        except DemoError:
            return False

    def stop(name):
        docker("stop", "--time", "25", name)
        state = json.loads(docker("inspect", name, capture=True))[0]["State"]
        require(state["ExitCode"] == 0 and not state["OOMKilled"], f"{name} graceful stop failed")
        docker("rm", name)
        containers.remove(name)

    try:
        run([ROOT / "scripts/generate-local-jwt-keys.sh"], env={
            **jwt_key_environment(stack.env), "MEALFLOW_JWT_KEY_DIR": str(keys)})
        # Synthetic keys are in a mode-0700 directory. Only the required key is mounted.
        for path in keys.glob("*.pem"):
            path.chmod(0o444)
        stack.compose_started = True
        run([*stack.compose, "up", "-d", "--wait", "--wait-timeout", "300", "user-db", "kafka"],
            env=stack.compose_env, timeout=360)
        run([ROOT / "scripts/bootstrap-local-db.sh", "user"], env=stack.compose_env)
        run([ROOT / "scripts/bootstrap-user-topic.sh"], env=stack.compose_env)
        docker("run", "--rm", "--network", network, "-e", "USER_MIGRATION_DATABASE_URL",
               f"mealflow/user-service:{tag}", "migrate",
               env={**stack.env, "USER_MIGRATION_DATABASE_URL": user_dsn(admin=True)})
        user_env = {"USER_DATABASE_URL": user_dsn(), "USER_HTTP_ADDR": "0.0.0.0:8080",
                    "USER_KAFKA_BROKERS": "kafka:29092", "USER_JWT_PRIVATE_KEY_FILE": "/key.pem"}
        user_port = stack.addresses["user-service"].split(":")[-1]
        gateway_port = stack.addresses["api-gateway"].split(":")[-1]
        user = launch("user-service", user_env, user_port, "user-private.pem", ("serve",))
        wait_for("User image readiness", lambda: healthy("http://" + stack.addresses["user-service"]))
        gateway = launch("api-gateway", {
            "GATEWAY_HTTP_ADDR": "0.0.0.0:8080", "GATEWAY_JWT_PUBLIC_KEY_FILE": "/key.pem",
            "GATEWAY_USER_URL": "http://user-service:8080",
        }, gateway_port, "user-public.pem")
        wait_for("Gateway image readiness", lambda: healthy(stack.base))
        credentials = {"email": "image@demo.example.test", "password": secrets.token_hex(24)}
        _, account = request(stack.base, "POST", "/auth/register", body=credentials, expected=(201,))
        require(account["role"] == "CUSTOMER", "unexpected registration role")
        stop(gateway)
        stop(user)
        count = stack.query("user", f"SELECT count(*) FROM users WHERE id={sql_id(account['id'])};")
        require(count == "1", "registered account did not survive service shutdown")
        failed = False
        print(json.dumps({"acceptance": "K01-AC1", "images": images,
                          "registration": 201, "accountId": account["id"],
                          "persistentRows": 1, "gracefulExits": 2}, indent=2))
    finally:
        try:
            for name in reversed(containers):
                docker("rm", "-f", name)
        finally:
            stack.close(failed)


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"K01 failed: {exc}", file=sys.stderr)
        sys.exit(1)
