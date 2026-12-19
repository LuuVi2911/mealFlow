"""Initialize disposable demo credentials without printing or overwriting them."""
import argparse
import base64
import json
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

from render import STATEFUL, TOKENS


def command(args, *, data=None):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True).stdout


def kubectl(*args, data=None):
    return command(["kubectl", *args], data=data)


def get_secret(ns, name):
    raw = kubectl("-n", ns, "get", "secret", name, "--ignore-not-found", "-o", "json")
    return {key: base64.b64decode(value).decode() for key, value in json.loads(raw)["data"].items()} if raw else None


def create_secret(ns, name, values, kind="Opaque"):
    if get_secret(ns, name) is None:
        kubectl("create", "-f", "-", data=json.dumps({"apiVersion": "v1", "kind": "Secret", "metadata": {
            "namespace": ns, "name": name}, "type": kind, "stringData": values}).encode())


def openssl_binary():
    for candidate in (shutil.which("openssl"), "/opt/homebrew/opt/openssl@3/bin/openssl", "/usr/local/opt/openssl@3/bin/openssl"):
        if candidate and Path(candidate).is_file() and command([candidate, "version"]).startswith(b"OpenSSL 3."):
            return candidate
    raise RuntimeError("OpenSSL 3 is required")


def initialize(ns):
    openssl = openssl_binary()
    context = kubectl("config", "current-context").decode().strip()
    if not (context.startswith("kind-") or context in ("docker-desktop", "minikube")):
        raise RuntimeError("use a local kind, Docker Desktop or minikube context")
    if not kubectl("get", "namespace", ns, "--ignore-not-found", "-o", "name"):
        kubectl("create", "namespace", ns)
    for name in STATEFUL:
        db = name + "-db"
        values = get_secret(ns, db)
        if values is None:
            values = {"POSTGRES_USER": name + "_admin", "POSTGRES_PASSWORD": secrets.token_hex(24),
                      "MEALFLOW_DB_USER": name + "_runtime", "MEALFLOW_DB_PASSWORD": secrets.token_hex(24)}
            create_secret(ns, db, values)
        for suffix, user, password in (("migration", "POSTGRES_USER", "POSTGRES_PASSWORD"),
                                       ("runtime", "MEALFLOW_DB_USER", "MEALFLOW_DB_PASSWORD")):
            create_secret(ns, name + "-" + suffix, {"url": f"postgres://{values[user]}:{values[password]}@{db}:5432/mealflow_{name}?sslmode=disable"})
    create_secret(ns, "internal-tokens", {key: secrets.token_hex(32) for key in TOKENS})
    create_secret(ns, "demo-invitations", {f"USER_{role}_INVITATION_TOKEN": secrets.token_hex(32) for role in ("OWNER", "OWNER_2", "DRIVER_A", "DRIVER_B")})
    private = get_secret(ns, "jwt-private")
    if private is None:
        private = {"private.pem": command([openssl, "genpkey", "-algorithm", "ED25519"]).decode()}
        create_secret(ns, "jwt-private", private)
    public = command([openssl, "pkey", "-pubout"], data=private["private.pem"].encode()).decode()
    existing = get_secret(ns, "jwt-public")
    if existing is not None and existing["public.pem"] != public:
        raise RuntimeError("existing public key differs from the signing key")
    create_secret(ns, "jwt-public", {"public.pem": public})
    if get_secret(ns, "ingress-tls") is None:
        with tempfile.TemporaryDirectory(prefix="mealflow-tls-") as directory:
            cert, key = Path(directory) / "cert.pem", Path(directory) / "key.pem"
            command([openssl, "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "30", "-subj", "/CN=localhost",
                     "-addext", "subjectAltName=DNS:localhost,IP:127.0.0.1", "-keyout", str(key), "-out", str(cert)])
            create_secret(ns, "ingress-tls", {"tls.crt": cert.read_text(), "tls.key": key.read_text()}, "kubernetes.io/tls")
    print("Synthetic Kubernetes secrets initialized")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", default="mealflow")
    args = parser.parse_args()
    try:
        initialize(args.namespace)
    except (RuntimeError, subprocess.CalledProcessError) as error:
        # Never echo Kubernetes Secret payloads or OpenSSL private output.
        raise SystemExit(f"cluster secret initialization failed ({type(error).__name__})") from None
