"""Exercise ingress rollout, lost checkout response, SSE and consumer recovery."""
import base64
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import uuid

from demo_local import ROOT, jwt_key_environment, private_environment, reserve_ports, run
from demo_recovery import ResumableStream
from demo_workflow import (DemoError, RESTAURANT, RICE, delivery_timeline, publish_catalog,
                           register_accounts, request, require, search_food, sql_id, wait_for)


class ClusterStack:
    def __init__(self, directory):
        self.directory = directory
        self.cluster = "mealflow-rollout-" + uuid.uuid4().hex[:8]
        self.env = {**jwt_key_environment(private_environment()), "KUBECONFIG": str(directory / "kubeconfig"), "MEALFLOW_TILT_PARALLEL_UPDATES": "1"}
        self.port = reserve_ports(1)[0]
        self.base = f"https://localhost:{self.port}"
        self.forward = None
        self.created = False
        self.invitations = {}
        self.images = {}

    def call(self, *args, capture=False, input_text=None, timeout=300):
        return run(args, env=self.env, capture=capture, input_text=input_text, timeout=timeout)

    def kube(self, *args, **kwargs):
        return self.call("kubectl", "-n", "mealflow", *args, **kwargs)

    def get(self, *args):
        return json.loads(self.kube("get", *args, "-o", "json", capture=True))

    def start(self):
        # Compile on the Docker host before the small local control plane starts.
        # Tilt still verifies and deploys these exact source images via build cache.
        self.call(ROOT / "scripts/build-images.sh", timeout=3600)
        self.created = True
        self.call("kind", "create", "cluster", "--name", self.cluster, "--image", "kindest/node:v1.35.0", "--wait", "180s", timeout=480)
        sys.path.insert(0, str(ROOT / "k8s"))
        from render import POSTGRES, KAFKA, ELASTICSEARCH, TRAEFIK
        for image in (POSTGRES, KAFKA, ELASTICSEARCH, TRAEFIK):
            present = subprocess.run(["docker", "image", "inspect", image], env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0
            if not present:
                self.call("docker", "pull", image, timeout=600)
            self.call("kind", "load", "docker-image", "--name", self.cluster, image, timeout=600)
        self.call("tilt", "ci", "--timeout", "25m", timeout=1560)
        for pod in self.get("pods")["items"]:
            name = pod["metadata"].get("labels", {}).get("app.kubernetes.io/name", "")
            if name.endswith("-service") or name == "api-gateway":
                self.images[pod["metadata"]["name"]] = pod["status"]["containerStatuses"][0]["imageID"]
        require(len(self.images) == 9, "expected nine ready application pods")
        cert = self.directory / "ingress.crt"
        cert.write_bytes(base64.b64decode(self.kube("get", "secret", "ingress-tls", "-o", "jsonpath={.data.tls\\.crt}", capture=True)))
        os.environ["SSL_CERT_FILE"] = str(cert)
        self.tls = ssl.create_default_context(cafile=str(cert))
        self.forward = subprocess.Popen(["kubectl", "-n", "mealflow", "port-forward", "svc/mealflow-ingress", f"{self.port}:443"],
                                        env=self.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        def ready():
            try:
                return request(self.base, "GET", "/readyz", expected=(204,))[0] == 204
            except DemoError:
                return False
        wait_for("TLS ingress ready", ready)
        self.seed()

    def seed(self):
        secret = self.get("secret", "demo-invitations")["data"]
        self.invitations = {role: base64.b64decode(secret[f"USER_{role}_INVITATION_TOKEN"]).decode()
                            for role in ("OWNER", "OWNER_2", "DRIVER_A", "DRIVER_B")}
        user = self.get("deployment", "user-service")["spec"]["template"]["spec"]["containers"][0]["image"]
        job = {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": "seed-invitations", "namespace": "mealflow"},
               "spec": {"backoffLimit": 0, "template": {"spec": {"restartPolicy": "Never", "automountServiceAccountToken": False,
                    "containers": [{"name": "seed", "image": user, "imagePullPolicy": "IfNotPresent", "args": ["seed-invitations"],
                        "envFrom": [{"secretRef": {"name": "demo-invitations"}}],
                        "env": [{"name": "USER_DATABASE_URL", "valueFrom": {"secretKeyRef": {"name": "user-runtime", "key": "url"}}}]}]}}}}
        self.kube("apply", "-f", "-", input_text=json.dumps(job))
        self.kube("wait", "--for=condition=complete", "job/seed-invitations", "--timeout=90s")
        self.kube("exec", "deployment/restaurant-service", "--", "/service", "seed-catalog")
        self.query("restaurant", (ROOT / "scripts/fixtures/demo-opening-hours.sql").read_text())
        self.kube("exec", "deployment/delivery-service", "--", "/service", "seed-drivers")

    def query(self, service, sql):
        return self.kube("exec", "-i", "statefulset/" + service + "-db", "--", "sh", "-eu", "-c",
                         'export PGPASSWORD="$MEALFLOW_DB_PASSWORD"; exec psql -X -h 127.0.0.1 -U "$MEALFLOW_DB_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -Atq',
                         input_text=sql, capture=True, timeout=30)

    def archive(self, order_id):
        return json.loads(self.kube("exec", "deployment/order-service", "--", "/service", "archive", "order", order_id, "1000", capture=True, timeout=30)) or []

    def endpoints(self, name):
        slices = self.get("endpointslices", "-l", "kubernetes.io/service-name=" + name)["items"]
        return sorted({endpoint["targetRef"]["name"] for item in slices for endpoint in item.get("endpoints", [])
                       if endpoint.get("conditions", {}).get("ready")})

    def logs(self, pod):
        return self.kube("logs", pod, capture=True, timeout=20)

    def scale(self, service, count):
        self.kube("scale", "deployment/" + service, "--replicas=" + str(count))
        if count:
            self.kube("rollout", "status", "deployment/" + service, "--timeout=120s")
        wait_for(f"{service} {count} ready endpoints", lambda: len(self.endpoints(service)) == count, timeout=90)
        if not count:
            wait_for(f"{service} pods terminated", lambda: not self.get("pods", "-l", "app.kubernetes.io/name=" + service)["items"], timeout=90)

    def close(self):
        if self.forward:
            self.forward.terminate()
            self.forward.wait(timeout=15)
        if self.created:
            self.call("kind", "delete", "cluster", "--name", self.cluster, timeout=180)


class GatewayStream(ResumableStream):
    def __init__(self, stack, token):
        super().__init__(stack.base, token)
        self.stack = stack
        self.gateway = None

    def connect(self):
        pods = self.stack.endpoints("api-gateway")
        before = {pod: self.stack.logs(pod).count("gateway stream admitted") for pod in pods}
        super().connect()
        def admitted():
            matches = [pod for pod in pods if self.stack.logs(pod).count("gateway stream admitted") > before[pod]]
            return matches[0] if len(matches) == 1 else None
        self.gateway = wait_for("gateway SSE admission", admitted, timeout=20)

    def connect_to(self, victim):
        for _ in range(5):
            if self.gateway == victim:
                return
            self.disconnect()
            self.connect()
        require(self.gateway == victim, "could not observe stream on the checkout gateway")

    def recover_removed_gateway(self, victim):
        require(self.gateway == victim and self.current is not None, "stream was not admitted by removed gateway")
        current = self.current
        current.thread.join(25)
        require(not current.thread.is_alive(), "stream still active after gateway endpoint removal")
        self.saved.extend(current.frames)
        self.last = current.last
        self.current = None
        cursor = self.last
        self.connect()
        require(self.gateway != victim, "reconnected SSE was served by removed gateway")
        return cursor


def rate_evidence(stack):
    pods = stack.endpoints("api-gateway")
    require(len(pods) == 2, "expected two ready gateways")
    def read(_):
        req = urllib.request.Request(stack.base + "/restaurants/" + RESTAURANT,
                                    headers={"Connection": "close", "X-Request-ID": str(uuid.uuid4())})
        try:
            response = urllib.request.urlopen(req, context=stack.tls, timeout=10)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            response.read()
            return response.status
    with ThreadPoolExecutor(max_workers=8) as pool:
        codes = list(pool.map(read, range(48)))
    require(all(code in (200, 429) for code in codes) and 200 in codes and 429 in codes, "unexpected rate probe results")
    counters = {}
    for pod in pods:
        log = stack.logs(pod)
        counts = [int(value) for value in re.findall(r"gateway rate limited.*rejections=(\d+)", log)]
        require("gateway upstream result" in log and counts, f"gateway {pod} did not serve and rate-limit fresh connections")
        counters[pod] = max(counts)
    # The seeded workflow deliberately raises demo quotas after proving defaults.
    traffic = json.dumps({bucket: {"PerMinute": 1200, "Burst": 200} for bucket in (
        "Auth", "Public", "Checkout", "Commands", "Stream", "ProtectedIP", "Other")})
    stack.kube("set", "env", "deployment/api-gateway", "GATEWAY_TRAFFIC_CONFIG=" + traffic)
    stack.kube("rollout", "status", "deployment/api-gateway", "--timeout=120s")
    wait_for("two ready demo gateways", lambda: len(stack.endpoints("api-gateway")) == 2)
    return {"readyReplicas": pods, "http200": codes.count(200), "http429": codes.count(429), "rejectionCounters": counters}


def checkout_failover(stack, stream, evidence):
    def operation(order_path, customer, checkout, key, correlation):
        order_id = order_path.rsplit("/", 1)[-1]
        order = sql_id(order_id)
        lost_request = str(uuid.uuid4())
        connection = http.client.HTTPSConnection("localhost", stack.port, context=stack.tls, timeout=15)
        try:
            connection.request("POST", order_path + "/checkout", body=json.dumps(checkout), headers={
                "Authorization": "Bearer " + customer, "Content-Type": "application/json", "Idempotency-Key": key,
                "X-Correlation-ID": correlation, "X-Request-ID": lost_request, "Connection": "close"})
            def committed():
                raw = stack.query("order", f"SELECT json_build_object('status',response_status,'body',convert_from(response_bytes,'UTF8')::jsonb) FROM command_results WHERE order_id={order} AND idempotency_key='{uuid.UUID(key)}';")
                return json.loads(raw) if raw else None
            saved = wait_for("checkout durable commit without reading HTTP response", committed, timeout=25)
            def original_gateway():
                matches = [pod for pod in stack.endpoints("api-gateway") if lost_request in stack.logs(pod)]
                return matches[0] if len(matches) == 1 else None
            victim = wait_for("original checkout gateway", original_gateway, timeout=20)
        finally:
            # The client closes without reading any response bytes.
            connection.close()
        require(saved["status"] == 200 and saved["body"]["orderId"] == order_id, "durable checkout response differs")
        stream.connect_to(victim)
        require(stream.current.failure is None, "stream failed before replica removal")
        for pod in stack.endpoints("api-gateway"):
            stack.kube("annotate", "pod", pod, "controller.kubernetes.io/pod-deletion-cost=" + ("-100" if pod == victim else "100"), "--overwrite")
        stack.scale("api-gateway", 1)
        survivors = stack.endpoints("api-gateway")
        require(len(survivors) == 1 and victim not in survivors, "checkout gateway did not leave ready endpoints")
        cursor = stream.recover_removed_gateway(victim)
        _, replay = request(stack.base, "POST", order_path + "/checkout", token=customer, body=checkout, key=key, correlation=correlation)
        require(replay == saved["body"], "cross-replica replay did not return saved checkout")
        count = stack.query("order", f"SELECT count(*) FROM outbox_events WHERE aggregate_id={order} AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested';")
        require(count == "1", "checkout replay produced duplicate payment requests")
        evidence.update({"orderId": order_id, "correlationId": correlation, "lostRequestId": lost_request, "removedGateway": victim,
                         "survivingGateway": survivors[0], "savedResponseStatus": saved["status"], "paymentRequests": 1,
                         "savedCursor": cursor, "resumedGateway": stream.gateway})
        return saved["body"], replay
    return operation


def isolated_upstream(stack):
    stack.scale("search-service", 0)
    try:
        failures = [request(stack.base, "GET", "/search?q=Rice", expected=(502, 503, 504))[0] for _ in range(6)]
        healthy, _ = request(stack.base, "GET", "/restaurants/" + RESTAURANT)
        require(healthy == 200, "Search outage disrupted another upstream")
    finally:
        stack.scale("search-service", 1)
    search_food(stack, RICE, 2)
    return {"searchFailures": failures, "restaurantStatus": healthy, "searchRecovered": True}


def main():
    with tempfile.TemporaryDirectory(prefix="mealflow-k03-") as temporary:
        stack = ClusterStack(Path(temporary))
        try:
            stack.start()
            rate = rate_evidence(stack)
            tokens, ids = register_accounts(stack)
            publish_catalog(stack, tokens["owner"])
            failover, consumer = {}, {}
            with GatewayStream(stack, tokens["customer"]) as stream:
                first = delivery_timeline(stack, tokens, ids, stream, True, 1)
                def before(order_id, assignment_id, delivery_id):
                    wait_for("pickup grant SSE", lambda: any(frame["data"].get("status") == "READY_FOR_PICKUP" for frame in stream.for_order(order_id)))
                    consumer.update({"orderId": order_id, "lastEventId": stream.disconnect(), "oldNotificationPods": stack.endpoints("notification-service")})
                    stack.scale("notification-service", 0)
                def after(order_id):
                    count = stack.query("notification", f"SELECT count(*) FROM notifications WHERE order_id={sql_id(order_id)} AND payload->>'orderStatus'='DELIVERED';")
                    require(count == "0", "terminal notification appeared while consumer was stopped")
                    stack.scale("notification-service", 1)
                    consumer.update({"terminalDuringOutage": 0, "newNotificationPods": stack.endpoints("notification-service")})
                    stream.connect()
                second = delivery_timeline(stack, tokens, ids, stream, False, 2, before, after, checkout_failover(stack, stream, failover))
                require(second["sse"][-1]["data"]["status"] == "DELIVERED", "terminal progress absent after replay")
                consumer["replayedCursors"] = [frame["cursor"] for frame in second["sse"] if frame["cursor"] > consumer["lastEventId"]]
                require(consumer["replayedCursors"] and consumer["newNotificationPods"] != consumer["oldNotificationPods"], "consumer restart evidence missing")
                failover["resumedCursors"] = [frame["cursor"] for frame in second["sse"] if frame["cursor"] > failover["savedCursor"]]
                require(failover["resumedCursors"], "no progress after Gateway failover")
            isolation = isolated_upstream(stack)
            result = {"acceptance": "K03-AC1", "cluster": stack.cluster, "imageIDs": stack.images, "GW-02": rate,
                      "GW-04": failover, "SSE-01": consumer, "FI-17": isolation, "orders": [first, second]}
            print(json.dumps(result, indent=2))
        finally:
            stack.close()


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"K03 failed: {exc}", file=sys.stderr)
        sys.exit(1)
