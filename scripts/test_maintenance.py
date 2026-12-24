import unittest

from maintenance import command


class MaintenanceTest(unittest.TestCase):
    def test_owner_allowlist_and_retention_policy(self):
        for name in ("gateway", "order;drop", ""):
            with self.assertRaises(ValueError):
                command(name, "dry-run")
        self.assertNotIn("outbox_events", command("search", "dry-run"))
        self.assertIn("expirable_displays", command("notification", "dry-run"))
        self.assertNotIn("expirable_displays", command("order", "dry-run"))
        with self.assertRaises(ValueError):
            command("order", "apply")
        with self.assertRaises(ValueError):
            command("notification", "delete")
