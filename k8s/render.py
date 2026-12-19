"""Render repeatable Kubernetes manifests for the MealFlow demo namespace."""
import argparse
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
STATEFUL = ("user", "order", "payment", "restaurant", "delivery", "notification", "search")
POSTGRES = "postgres:17.6-alpine"
KAFKA = "apache/kafka:4.1.1"
ELASTICSEARCH = "docker.elastic.co/elasticsearch/elasticsearch:8.19.0"
TRAEFIK = "traefik:v3.6.13"


def obj(kind, name, ns, spec=None, api="v1", **fields):
    metadata = {"name": name}
    if ns:
        metadata["namespace"] = ns
    result = {"apiVersion": api, "kind": kind, "metadata": metadata, **fields}
    if spec is not None:
        result["spec"] = spec
    return result


def labels(name):
    return {"app.kubernetes.io/name": name}


def env(name, value):
    return {"name": name, "value": str(value)}


def secret(name, secret_name, key=None):
    return {"name": name, "valueFrom": {"secretKeyRef": {"name": secret_name, "key": key or name}}}


def resources(memory="32Mi", limit="256Mi", cpu="25m"):
    return {"requests": {"cpu": cpu, "memory": memory}, "limits": {"memory": limit}}


def probe(path, port=8080):
    return {"httpGet": {"path": path, "port": port}, "periodSeconds": 3, "timeoutSeconds": 2,
            "failureThreshold": 10}


def exec_probe(command, period=5):
    return {"exec": {"command": command}, "periodSeconds": period, "timeoutSeconds": 5,
            "failureThreshold": 30}


def service(name, ns, port, target=None):
    return obj("Service", name, ns, {"type": "ClusterIP", "selector": labels(name),
               "ports": [{"name": "tcp", "port": port, "targetPort": target or port}]})


def template(name, container, **pod_fields):
    return {"metadata": {"labels": labels(name)}, "spec": {
        "automountServiceAccountToken": False, "terminationGracePeriodSeconds": 30,
        "containers": [container], **pod_fields}}


def deployment(name, ns, container, replicas=1, **pod_fields):
    return obj("Deployment", name, ns, {"replicas": replicas, "selector": {"matchLabels": labels(name)},
               "template": template(name, container, **pod_fields)}, api="apps/v1")


def persistent(name, ns, container, mount, port, size, **pod_fields):
    container.setdefault("volumeMounts", []).append({"name": "data", "mountPath": mount})
    yield service(name, ns, port)
    yield obj("StatefulSet", name, ns, {"serviceName": name, "replicas": 1,
              "selector": {"matchLabels": labels(name)}, "template": template(name, container, **pod_fields),
              "volumeClaimTemplates": [{"metadata": {"name": "data"}, "spec": {
                  "accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": size}}}}]}, api="apps/v1")


def job(name, ns, container):
    return obj("Job", name, ns, {"backoffLimit": 0, "activeDeadlineSeconds": 240,
               "template": template(name, container, restartPolicy="Never")}, api="batch/v1")


def schema_version(name):
    return max(int(p.name.split("_")[0]) for p in (ROOT / f"{name}-service/internal/repository/migrations").glob("*.up.sql"))


def postgres(name, ns):
    db = name + "-db"
    container = {"name": db, "image": POSTGRES, "ports": [{"containerPort": 5432}],
                 "env": [env("POSTGRES_DB", "mealflow_" + name)] + [secret(key, db) for key in (
                     "POSTGRES_USER", "POSTGRES_PASSWORD", "MEALFLOW_DB_USER", "MEALFLOW_DB_PASSWORD")],
                 "resources": resources("48Mi", "256Mi"),
                 "readinessProbe": exec_probe(["sh", "-ec", 'pg_isready -h 127.0.0.1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"']),
                 "volumeMounts": [{"name": "bootstrap", "mountPath": "/docker-entrypoint-initdb.d/10-runtime.sql", "subPath": "bootstrap.sql", "readOnly": True}]}
    yield from persistent(db, ns, container, "/var/lib/postgresql/data", 5432, "1Gi",
                          volumes=[{"name": "bootstrap", "configMap": {"name": "db-bootstrap"}}])


def infra(ns):
    yield obj("ConfigMap", "db-bootstrap", ns, data={"bootstrap.sql": (ROOT / "scripts/bootstrap-runtime-role.sql").read_text()})
    for name in STATEFUL:
        yield from postgres(name, ns)
    broker_settings = {
        "KAFKA_NODE_ID": 1, "KAFKA_PROCESS_ROLES": "broker,controller",
        "KAFKA_LISTENERS": "BROKER://:29092,CONTROLLER://:29093", "KAFKA_ADVERTISED_LISTENERS": "BROKER://kafka:29092",
        "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP": "BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT", "KAFKA_INTER_BROKER_LISTENER_NAME": "BROKER",
        "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER", "KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:29093",
        "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR": 1, "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": 1,
        "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR": 1, "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS": 0,
        "KAFKA_LOG_DIRS": "/var/lib/kafka/data", "KAFKA_HEAP_OPTS": "-Xms256m -Xmx384m", "CLUSTER_ID": "MkU3OEVBNTcwNTJENDM2Qk",
    }
    yield from persistent("kafka", ns, {"name": "kafka", "image": KAFKA, "env": [env(k, v) for k, v in broker_settings.items()],
        "ports": [{"containerPort": 29092}], "resources": resources("256Mi", "768Mi", "100m"),
        "readinessProbe": {"tcpSocket": {"port": 29092}, "periodSeconds": 3, "timeoutSeconds": 2, "failureThreshold": 30}},
        "/var/lib/kafka/data", 29092, "2Gi", securityContext={"fsGroup": 1000})
    yield job("kafka-topics", ns, {"name": "topics", "image": KAFKA, "env": [env("KAFKA_HEAP_OPTS", "-Xms32m -Xmx128m")],
        "command": ["sh", "-ec", 'for service in user order payment restaurant delivery notification; do /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic "mealflow.$service.events.v1" --partitions 3 --replication-factor 1; done'],
        "resources": resources("64Mi", "384Mi")})
    yield from persistent("elasticsearch", ns, {"name": "elasticsearch", "image": ELASTICSEARCH,
        "env": [env(k, v) for k, v in {"discovery.type": "single-node", "xpack.security.enabled": "false", "xpack.watcher.enabled": "false", "node.roles": "master,data,ingest", "ES_JAVA_OPTS": "-Xms512m -Xmx512m -XX:ActiveProcessorCount=2"}.items()],
        "ports": [{"containerPort": 9200}], "resources": resources("640Mi", "1280Mi", "100m"),
        "readinessProbe": exec_probe(["curl", "-fsS", "http://localhost:9200/_cluster/health?wait_for_status=yellow"], 10)},
        "/usr/share/elasticsearch/data", 9200, "2Gi", securityContext={"fsGroup": 1000})


def app_config(name, trusted):
    if name == "api-gateway":
        return {"GATEWAY_HTTP_ADDR": "0.0.0.0:8080", "GATEWAY_JWT_PUBLIC_KEY_FILE": "/jwt/public.pem", "GATEWAY_TRUSTED_PROXIES": trusted,
                **{f"GATEWAY_{service.upper()}_URL": f"http://{service}-service:8080" for service in STATEFUL if service != "payment"}}
    prefix = name.upper()
    values = {f"{prefix}_HTTP_ADDR": "0.0.0.0:8080", f"{prefix}_KAFKA_BROKERS": "kafka:29092"}
    if name == "user":
        values["USER_JWT_PRIVATE_KEY_FILE"] = "/jwt/private.pem"
    elif name in ("order", "restaurant", "delivery", "notification"):
        values[f"{prefix}_JWT_PUBLIC_KEY_FILE"] = "/jwt/public.pem"
    if name == "order":
        values.update({f"ORDER_{service.upper()}_URL": f"http://{service}-service:8080" for service in ("restaurant", "delivery", "payment")})
    if name == "delivery":
        values.update({"DELIVERY_ORDER_URL": "http://order-service:8080", "DELIVERY_ROUTE_FIXTURE_FILE": "/fixtures/route-fixture-v1.json", "DELIVERY_DRIVER_FIXTURE_FILE": "/fixtures/demo-drivers-v1.json"})
    if name == "search":
        values["SEARCH_ELASTICSEARCH_URL"] = "http://elasticsearch:9200"
    return values


TOKENS = {"RESTAURANT_ORDER_SERVICE_TOKEN": ("order", "restaurant"), "DELIVERY_ORDER_SERVICE_TOKEN": ("order", "delivery"),
          "PAYMENT_ORDER_SERVICE_TOKEN": ("order", "payment"), "ORDER_DELIVERY_SERVICE_TOKEN": ("order", "delivery")}


def app(name, ns, tag, trusted):
    gateway = name == "api-gateway"
    module = name if gateway else name + "-service"
    image = f"mealflow/{module}:{tag}"
    yield obj("ConfigMap", module, ns, data=app_config(name, trusted))
    container = {"name": module, "image": image, "imagePullPolicy": "IfNotPresent", "ports": [{"containerPort": 8080}],
                 "envFrom": [{"configMapRef": {"name": module}}], "env": [], "resources": resources(),
                 "readinessProbe": probe("/readyz"), "livenessProbe": probe("/healthz"),
                 "securityContext": {"runAsNonRoot": True, "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}}
    volumes = []
    if gateway or name in ("user", "order", "restaurant", "delivery", "notification"):
        key = "jwt-private" if name == "user" else "jwt-public"
        volumes.append({"name": "jwt", "secret": {"secretName": key}})
        container["volumeMounts"] = [{"name": "jwt", "mountPath": "/jwt", "readOnly": True}]
    if name == "delivery":
        yield obj("ConfigMap", "location-fixture-v1", ns, data={"route-fixture-v1.json": (ROOT / "delivery-service/cmd/delivery-service/route-fixture-v1.json").read_text(),
                           "demo-drivers-v1.json": (ROOT / "scripts/fixtures/demo-drivers-v1.json").read_text()})
        volumes.append({"name": "fixtures", "configMap": {"name": "location-fixture-v1"}})
        container["volumeMounts"].append({"name": "fixtures", "mountPath": "/fixtures", "readOnly": True})
    pod_fields = {"volumes": volumes}
    if not gateway:
        prefix = name.upper()
        version = schema_version(name)
        container["env"] = [secret(prefix + "_DATABASE_URL", name + "-runtime", "url")] + [secret(token, "internal-tokens") for token, owners in TOKENS.items() if name in owners]
        yield job(f"{name}-migrate-v{version}", ns, {"name": "migrate", "image": image, "imagePullPolicy": "IfNotPresent", "args": ["migrate"],
             "env": [secret(prefix + "_MIGRATION_DATABASE_URL", name + "-migration", "url")], "resources": resources()})
        pod_fields["initContainers"] = [{"name": "wait-for-schema", "image": POSTGRES,
            "command": ["sh", "-ec", 'until [ "$(psql "$DATABASE_URL" -Atq -c \'SELECT version FROM schema_migrations WHERE NOT dirty\' 2>/dev/null)" = "$EXPECTED_SCHEMA" ]; do sleep 2; done'],
            "env": [secret("DATABASE_URL", name + "-runtime", "url"), env("EXPECTED_SCHEMA", version)], "resources": resources()}]
    yield service(module, ns, 8080)
    yield deployment(module, ns, container, replicas=2 if gateway else 1, **pod_fields)


def ingress(ns):
    name = "mealflow-ingress"
    yield obj("ServiceAccount", name, ns)
    yield obj("Role", name, ns, api="rbac.authorization.k8s.io/v1", rules=[
        {"apiGroups": [""], "resources": ["services", "secrets", "endpoints"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": ["networking.k8s.io"], "resources": ["ingresses", "ingresses/status"], "verbs": ["get", "list", "watch", "update"]}])
    yield obj("RoleBinding", name, ns, api="rbac.authorization.k8s.io/v1",
              roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name},
              subjects=[{"kind": "ServiceAccount", "name": name, "namespace": ns}])
    yield obj("ClusterRole", name, None, api="rbac.authorization.k8s.io/v1", rules=[
        {"apiGroups": ["networking.k8s.io"], "resources": ["ingressclasses"], "verbs": ["get", "list", "watch"]},
        {"apiGroups": [""], "resources": ["nodes"], "verbs": ["get", "list", "watch"]}])
    yield obj("ClusterRoleBinding", name, None, api="rbac.authorization.k8s.io/v1", roleRef={"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": name},
              subjects=[{"kind": "ServiceAccount", "name": name, "namespace": ns}])
    yield obj("IngressClass", "mealflow", None, {"controller": "traefik.io/ingress-controller"}, api="networking.k8s.io/v1")
    yield deployment(name, ns, {"name": name, "image": TRAEFIK, "args": [
        "--providers.kubernetesingress=true", "--providers.kubernetesingress.ingressclass=mealflow", f"--providers.kubernetesingress.namespaces={ns}",
        "--entrypoints.websecure.address=:8443", "--entrypoints.websecure.transport.respondingtimeouts.idletimeout=90s",
        "--entrypoints.websecure.transport.respondingtimeouts.writetimeout=0s", "--entrypoints.health.address=:9000", "--ping=true", "--ping.entrypoint=health",
        "--accesslog=true", "--accesslog.format=json"], "ports": [{"containerPort": 8443}, {"containerPort": 9000}],
        "readinessProbe": probe("/ping", 9000), "livenessProbe": probe("/ping", 9000), "resources": resources()},
        serviceAccountName=name, automountServiceAccountToken=True)
    yield service(name, ns, 443, 8443)
    route = obj("Ingress", "gateway", ns, {"ingressClassName": "mealflow", "tls": [{"hosts": ["localhost"], "secretName": "ingress-tls"}],
        "rules": [{"host": "localhost", "http": {"paths": [{"path": "/", "pathType": "Prefix", "backend": {"service": {"name": "api-gateway", "port": {"number": 8080}}}}]}}]}, api="networking.k8s.io/v1")
    route["metadata"]["annotations"] = {"traefik.ingress.kubernetes.io/router.entrypoints": "websecure", "traefik.ingress.kubernetes.io/router.tls": "true"}
    yield route


def render(ns, tag, trusted):
    yield obj("Namespace", ns, None)
    yield from infra(ns)
    for name in (*STATEFUL, "api-gateway"):
        yield from app(name, ns, tag, trusted)
    yield from ingress(ns)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="mealflow")
    parser.add_argument("--tag", default="dev")
    parser.add_argument("--trusted-proxies", default="10.244.0.0/16")
    args = parser.parse_args()
    print("\n---\n".join(json.dumps(item, indent=2) for item in render(args.namespace, args.tag, args.trusted_proxies)))
