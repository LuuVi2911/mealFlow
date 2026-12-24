import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory

from demo_local import MODULES, STATEFUL
from local_stack import ComposeStack, compose_apps


class LocalStackTest(unittest.TestCase):
    def test_local_workflow_has_no_cluster_dependencies(self):
        root = Path(__file__).resolve().parents[1]
        retired = ("Tiltfile", "k8s", "scripts/verify-cluster.sh", "scripts/verify_cluster.py",
                   "scripts/verify-manifests.sh", "scripts/verify_manifests.py")
        self.assertEqual([name for name in retired if (root / name).exists()], [])
        for path in [root / "Makefile", root / "README.md", *(root / "scripts").glob("*.py"),
                     *(root / "scripts").glob("*.sh")]:
            if path != Path(__file__).resolve():
                self.assertNotRegex(path.read_text(),
                                    r"(?i)\b(kubectl|tilt|k8s|kind create|verify[-_](cluster|manifests))\b", str(path))

    def test_only_gateway_is_published_and_runtime_is_restricted(self):
        apps = compose_apps("revision", 8080, "/private/fixture")
        self.assertEqual(set(apps), set(MODULES))
        for module, app in apps.items():
            self.assertEqual(app["profiles"], ["apps"])
            self.assertEqual(app["image"], f"mealflow/{module}:revision")
            self.assertEqual(app.get("ports", []),
                             ["127.0.0.1:8080:8080"] if module == "api-gateway" else [])
            self.assertTrue(all(mount.endswith(":ro") for mount in app.get("volumes", [])))
            self.assertFalse(any("ADMIN" in key or "MIGRATION" in key for key in app["environment"]))
        for name in STATEFUL:
            app = apps[name + "-service"]
            self.assertEqual(app["environment"][name.upper()+"_KAFKA_BROKERS"], "kafka:29092")
            self.assertIn(name+"-db", app["depends_on"])

    @patch.dict("os.environ", {"ORDER_PEAK_PROCESSES": "7", "ORDER_JOB_CONNECTIONS": "9"})
    def test_pool_settings_reach_only_the_owner(self):
        with TemporaryDirectory() as path, patch("demo_local.reserve_ports", return_value=range(20000, 20020)):
            stack = ComposeStack(Path(path))
            for name in STATEFUL:
                for env in (stack.runtime(name), stack.apps[name + "-service"]["environment"]):
                    self.assertEqual(env.get("ORDER_PEAK_PROCESSES"), "7" if name == "order" else None)
                    self.assertEqual(env.get("ORDER_JOB_CONNECTIONS"), "9" if name == "order" else None)

    def test_restart_reuses_private_project_and_seeds(self):
        with TemporaryDirectory() as path, patch("demo_local.reserve_ports", return_value=range(20000, 20020)):
            first = ComposeStack(Path(path))
            second = ComposeStack(Path(path))
            self.assertEqual(first.project, second.project)
            self.assertEqual(first.base, second.base)
            self.assertEqual(first.config, second.config)
            self.assertEqual(first.tokens, second.tokens)
            self.assertEqual(first.invitations, second.invitations)
            self.assertEqual((Path(path) / "stack.json").stat().st_mode & 0o777, 0o600)
            self.assertNotIn(first.tokens["ORDER_DELIVERY_SERVICE_TOKEN"], first.overlay.read_text())
