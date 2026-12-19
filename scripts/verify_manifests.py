"""Validate the real local Kubernetes and Tilt workflow in a disposable kind cluster."""
import base64
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from demo_local import ROOT, jwt_key_environment, private_environment, reserve_ports, run
from demo_workflow import DemoError, require, wait_for


def main():
    cluster = "mealflow-verify-" + uuid.uuid4().hex[:8]
    with tempfile.TemporaryDirectory(prefix="mealflow-k02-") as tmp:
        directory = Path(tmp)
        env = {**jwt_key_environment(private_environment()), "KUBECONFIG": str(directory / "kubeconfig")}

        def call(*args, capture=False, input_text=None, timeout=300):
            return run(args, env=env, capture=capture, input_text=input_text, timeout=timeout)

        def kube(*args, **kwargs):
            return call("kubectl", "-n", "mealflow", *args, **kwargs)

        created = False
        try:
            created = True
            call("kind", "create", "cluster", "--name", cluster, "--image", "kindest/node:v1.35.0", "--wait", "180s", timeout=480)
            # Pull/load the pinned infrastructure once on the Docker host. This
            # avoids repeated registry pulls by the disposable kind container.
            sys.path.insert(0, str(ROOT / "k8s"))
            from render import POSTGRES, KAFKA, ELASTICSEARCH, TRAEFIK
            for image in (POSTGRES, KAFKA, ELASTICSEARCH, TRAEFIK):
                present = subprocess.run(["docker", "image", "inspect", image], env=env,
                                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
                if not present:
                    call("docker", "pull", image, timeout=600)
                call("kind", "load", "docker-image", "--name", cluster, image, timeout=600)
            # Dry-run validation covers every rendered object against the disposable API server.
            manifests = call("python3", "-B", "k8s/render.py", capture=True)
            call("python3", "-B", "k8s/cluster_secrets.py")
            kube("apply", "--dry-run=server", "-f", "-", input_text=manifests)
            call("tilt", "ci", "--timeout", "25m", timeout=1560)
            deployments = json.loads(kube("get", "deployments", "-o", "json", capture=True))["items"]
            apps = {item["metadata"]["name"]: item["status"].get("readyReplicas", 0) for item in deployments}
            require(len(apps) == 9 and apps["api-gateway"] == 2 and all(apps.values()), "deployments did not become ready")
            jobs = json.loads(kube("get", "jobs", "-o", "json", capture=True))["items"]
            require(len(jobs) == 8 and all(item["status"].get("succeeded") == 1 for item in jobs), "required migration/topic jobs did not succeed")
            services = json.loads(kube("get", "services", "-o", "json", capture=True))["items"]
            require(all(item["spec"]["type"] == "ClusterIP" for item in services), "unexpected exposed service")
            routes = json.loads(kube("get", "ingress", "-o", "json", capture=True))["items"]
            require(len(routes) == 1 and routes[0]["spec"]["rules"][0]["http"]["paths"][0]["backend"]["service"]["name"] == "api-gateway", "Gateway is not the sole ingress")
            port = reserve_ports(1)[0]
            cert = directory / "ingress.crt"
            cert.write_bytes(base64.b64decode(kube("get", "secret", "ingress-tls", "-o", "jsonpath={.data.tls\\.crt}", capture=True)))
            with subprocess.Popen(["kubectl", "-n", "mealflow", "port-forward", "svc/mealflow-ingress", f"{port}:443"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL) as forward:
                try:
                    def ingress_ready():
                        result = subprocess.run(["curl", "--silent", "--fail", "--cacert", str(cert), "-o", "/dev/null", "-w", "%{http_code}",
                                                 f"https://localhost:{port}/readyz"], env=env, capture_output=True, timeout=5)
                        return result.returncode == 0 and result.stdout == b"204"
                    wait_for("TLS ingress readiness", ingress_ready)
                finally:
                    forward.terminate()
            # A fresh isolated User database with a deliberately broken migration URL.
            failure_ns = "mealflow-migration-failure"
            call("python3", "-B", "k8s/cluster_secrets.py", "--namespace", failure_ns)
            from render import app, postgres, obj
            config = obj("ConfigMap", "db-bootstrap", failure_ns, data={"bootstrap.sql": (ROOT / "scripts/bootstrap-runtime-role.sql").read_text()})
            database = [config, *postgres("user", failure_ns)]
            call("kubectl", "apply", "-f", "-", input_text="\n---\n".join(json.dumps(item) for item in database))
            call("kubectl", "-n", failure_ns, "rollout", "status", "statefulset/user-db", "--timeout=180s")
            objects = list(app("user", failure_ns, "dev", "10.244.0.0/16"))
            # Tilt assigns content-addressed tags; use the actual image loaded on the node.
            ready_user = next(item for item in deployments if item["metadata"]["name"] == "user-service")
            image = ready_user["spec"]["template"]["spec"]["containers"][0]["image"]
            for item in objects:
                if item["kind"] in ("Deployment", "Job"):
                    container = item["spec"]["template"]["spec"]["containers"][0]
                    container["image"] = image
                    if item["kind"] == "Job":
                        migration = item["metadata"]["name"]
                        container["env"] = [{"name": "USER_MIGRATION_DATABASE_URL", "value": "postgres://invalid:invalid@user-db:5432/mealflow_user?sslmode=disable"}]
            call("kubectl", "apply", "-f", "-", input_text="\n---\n".join(json.dumps(item) for item in objects))
            call("kubectl", "-n", failure_ns, "wait", "--for=condition=Failed", "job/" + migration, "--timeout=180s")
            state = json.loads(call("kubectl", "-n", failure_ns, "get", "deployment", "user-service", "-o", "json", capture=True))
            require(state["status"].get("readyReplicas", 0) == 0, "service became ready after migration failure")
            slices = json.loads(call("kubectl", "-n", failure_ns, "get", "endpointslices", "-l", "kubernetes.io/service-name=user-service", "-o", "json", capture=True))["items"]
            require(not any(endpoint.get("conditions", {}).get("ready") for item in slices for endpoint in item.get("endpoints", [])),
                    "failed migration exposed a ready endpoint")
            print(json.dumps({"acceptance": "K02-AC1", "deployments": apps, "successfulJobs": len(jobs), "ingressHTTP": 204,
                              "failedMigrationReadyReplicas": 0}, indent=2))
        finally:
            if created:
                call("kind", "delete", "cluster", "--name", cluster, timeout=180)


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"K02 failed: {exc}", file=sys.stderr)
        sys.exit(1)
