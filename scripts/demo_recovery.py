"""Run the Section 4 failure matrix and preserve actual test/system evidence."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import uuid

from demo_local import LocalStack, ROOT, private_environment
from demo_workflow import (
    DemoError, Stream, delivery_timeline, publish_catalog, register_accounts,
    request, require, sql_id, wait_for,
)

# Each local case identifies its actual owning tests. Cluster-only observations
# are recorded for K03, whose prerequisites include E02.
CASES = {
    "FI-01": ("Draft expiry waits on a lock; 410, one expiry fact, no payment.",
              ("order:TestDraftExpiry", "order:TestCheckoutIdempotency")),
    "FI-02": ("Checkout races/replay preserve one immutable order and payment request; changed key input is 409.",
              ("order:TestCheckoutIdempotency",)),
    "FI-03": ("Invalid/stale terms, unavailable dependency and changed prices reject checkout.",
              ("restaurant:TestQuoteConsistency", "order:TestDraftQuote", "order:TestCheckoutIdempotency")),
    "FI-04": ("Both cancellation/authorization lock outcomes and durable handoff counts.",
              ("order:TestCancelAuthorizationRace", "order:TestPaymentReconciliation")),
    "FI-05": ("Deterministic decline, pending unknown decision, no premature kitchen handoff.",
              ("payment:TestPaymentDecision", "order:TestCancelAuthorizationRace", "order:TestPaymentReconciliation")),
    "FI-06": ("Owner rejection/expiry and no erroneous dispatch.",
              ("restaurant:TestKitchenTransitionRace", "order:TestOrderTransitions", "order:TestOrderLifecycleReplay")),
    "FI-07": ("Decline, equality expiry, offline race, late acceptance denied.",
              ("delivery:TestOfferConsentAndExpiry",)),
    "FI-08": ("Independent worker contention permits one reservation.",
              ("delivery:TestDispatchContention", "delivery:TestOfferConsentAndExpiry")),
    "FI-09": ("Absolute dispatch deadline NO_DRIVER and kitchen cancellation/loss.",
              ("delivery:TestOfferConsentAndExpiry", "order:TestOrderLifecycleReplay", "restaurant:TestKitchenTransitionRace")),
    "FI-10": ("Either readiness order and simultaneous lock race yield one grant.",
              ("order:TestOrderLifecycleReplay", "delivery:TestDriverFulfilment")),
    "FI-11": ("Durable stall alert without an invented assignment or pickup.",
              ("order:TestOrderLifecycleReplay", "delivery:TestDriverFulfilment")),
    "FI-12": ("Pre-pickup failure releases reservation, revokes grant and cancels kitchen.",
              ("delivery:TestDriverFulfilment", "order:TestOrderLifecycleReplay", "restaurant:TestKitchenTransitionRace")),
    "FI-13": ("After-pickup failure creates review and prevents another pickup.",
              ("delivery:TestDriverFulfilment", "order:TestOrderLifecycleReplay")),
    "FI-14": ("Wrong actor receives role/resource denial without writes.",
              ("api-gateway:TestGatewayPolicy", "restaurant:TestOwnerCatalogRace",
               "restaurant:TestKitchenTransitionRace", "delivery:TestDriverFulfilment")),
    "FI-15": ("Rate rejection does not consume upstream work.",
              ("api-gateway:TestGatewayTrafficControls", "api-gateway:TestBoundedBucketsAndTrustedClientIP")),
    "FI-16": ("Gateway replica removal; cluster-only K03.", ()),
    "FI-17": ("Circuit isolation, concurrency caps and unavailable upstream; cluster portion in K03.",
              ("api-gateway:TestGatewayTrafficControls", "api-gateway:TestGatewayIndependentConcurrencyCaps",
               "api-gateway:TestGatewayKnownUnavailableRetryHint")),
    "FI-18": ("Reset/malformed upstream response, safe error logs and no mutation retry.",
              ("api-gateway:TestGatewayTimeout",)),
    "FI-19": ("Deadline returns 504 and a replay does not duplicate checkout.",
              ("api-gateway:TestGatewayTimeout", "order:TestCheckoutIdempotency")),
    "FI-20": ("Lock contention or interrupted work has no partial snapshot/outbox or receipt.",
              ("order:TestCheckoutIdempotency", "order:TestDeferredEvent")),
    "FI-21": ("Real paused Kafka, committed unpublished draft fact, publisher crash/recovery and archive replay.",
              ("user:TestOutboxRecovery", "user:TestOutboxLeadershipLoss", "order:TestArchiveRecovery", "system:kafka")),
    "FI-22": ("Malformed/out-of-order and duplicate facts do not regress state or block another order.",
              ("contracts:TestEventFixtures", "order:TestDeferredEvent", "order:TestOrderLifecycleReplay")),
    "FI-23": ("Notification offline through fulfilment and SSE cursor replay on restart; slow reader and scope tests.",
              ("notification:TestNotificationInbox", "notification:TestNotificationStreamReplay",
               "notification:TestStreamWriteDeadline", "system:notification")),
    "FI-24": ("Stale Search tombstone, real outage/rebuild and authoritative Restaurant quote.",
              ("restaurant:TestQuoteConsistency", "order:TestCheckoutIdempotency",
               "search:TestSearchIndexRecovery", "search:TestSearchRebuild")),
    "TTL-01": ("Exact 299/300/301 expiry without the worker.",
               ("order:TestDraftExpiry", "order:TestCheckoutIdempotency")),
    "TTL-02": ("Checkout lock crosses expiry, committed response replays after expiry.",
               ("order:TestCheckoutIdempotency",)),
    "LOC-01": ("Offline fees and unsupported destinations/route.",
               ("delivery:TestOfflineRouteQuote",)),
    "LOC-02": ("Pickup zone eligibility, changed price and frozen checkout.",
               ("order:TestDraftQuote", "order:TestCheckoutIdempotency", "delivery:TestDispatchContention")),
    "GW-01": ("Checkout burst and per-customer quota.",
              ("api-gateway:TestGatewayTrafficControls",)),
    "GW-02": ("Two real replicas, readiness removal and per-replica limits; cluster-only K03.", ()),
    "GW-03": ("Five failures, isolated circuit and recovery probe.",
              ("api-gateway:TestGatewayTrafficControls",)),
    "GW-04": ("Local lost checkout retry; cluster portion in K03.",
              ("order:TestCheckoutIdempotency", "api-gateway:TestGatewayTimeout")),
    "SSE-01": ("Durable local cursor replay, recipient isolation and final state; cluster portion in K03.",
               ("notification:TestNotificationStreamReplay", "system:notification")),
}


def evidence_directory():
    requested = os.environ.get("MEALFLOW_RECOVERY_EVIDENCE_DIR")
    if requested:
        path = Path(requested).resolve()
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        require(not any(path.iterdir()), "recovery evidence directory must be empty")
        return path
    return Path(tempfile.mkdtemp(prefix="mealflow-recovery-evidence-"))


def execute_tests(module, names, directory, extra_env=None):
    target = ROOT / (module if module in ("api-gateway", "contracts") else module + "-service")
    output = directory / (module + ".jsonl")
    env = {**private_environment(), "GOWORK": "off", **(extra_env or {})}
    pattern = "^(" + "|".join(sorted(names)) + ")$"
    command = ["go", "test", "-json", "-p", "1", "-count=1", "-timeout", "20m"]
    # These modules also contain E02 evidence-log changes, so verify their
    # complete test suites while collecting the specific owning checks.
    if module not in ("api-gateway", "order", "delivery", "user", "restaurant"):
        command.extend(["-run", pattern])
    command.append("./...")
    print(f"E02 running {module}: {', '.join(sorted(names))}", file=sys.stderr)
    with output.open("w") as log:
        process = subprocess.Popen(
            command,
            cwd=target, env=env, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            exit_code = process.wait(timeout=1260)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
            raise DemoError(f"{module} failure tests timed out")
    passed, executed = set(), set()
    with output.open() as log:
        for line in log:
            try:
                entry = json.loads(line)
            except ValueError:
                continue
            if entry.get("Test") not in names:
                continue
            if entry.get("Action") == "run":
                executed.add(entry["Test"])
            elif entry.get("Action") == "pass":
                passed.add(entry["Test"])
    if exit_code or passed != names or executed != names:
        raise DemoError(f"{module} failure tests did not all pass; see {output}; missing {sorted(names - passed)}")
    return {f"{module}:{name}": output.name for name in passed}


class ResumableStream:
    def __init__(self, base, token):
        self.base = base
        self.token = token
        self.current = None
        self.saved = []
        self.last = 0

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.disconnect()

    def connect(self):
        require(self.current is None, "SSE already connected")
        self.current = Stream(self.base, self.token, self.last)
        self.current.__enter__()

    def disconnect(self):
        if self.current is None:
            return self.last
        current = self.current
        current.close()
        if current.failure:
            raise DemoError(current.failure)
        self.saved.extend(current.frames)
        self.last = current.last
        self.current = None
        return self.last

    def for_order(self, order_id):
        frames = [frame for frame in self.saved if frame["data"].get("orderId") == order_id]
        if self.current:
            frames.extend(self.current.for_order(order_id))
        return frames


def kafka_recovery(stack, tokens, ids):
    base = stack.base
    correlation = str(uuid.uuid4())
    stack.set_broker_paused(True)
    try:
        _, draft = request(base, "POST", "/orders", token=tokens["customer"],
                           correlation=correlation, body={}, expected=(201,))
        order_id = draft["orderId"]
        order = sql_id(order_id)
        pending = json.loads(stack.query("order", f"""
            SELECT json_build_object('eventId',event_id,'published',published_at IS NOT NULL)
            FROM outbox_events WHERE aggregate_id={order}
              AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.progress-updated';
        """))
        require(pending and not pending["published"], "paused broker did not leave durable unpublished fact")
        require(not stack.archive(order_id), "archive already observed paused broker fact")
        require(draft["status"] == "DRAFT" and draft["version"] == 1, "paused broker draft did not commit")
        stack.stop_process("order-service", crash=True)
    finally:
        stack.set_broker_paused(False)
    stack.restart("order")

    def recovered():
        # Docker Desktop can temporarily delay database/CLI connections while
        # the paused broker and consumers reconnect. Poll the durable boundary.
        try:
            published = stack.query("order", f"""
                SELECT count(*) FROM outbox_events WHERE aggregate_id={order}
                  AND event_id={sql_id(pending['eventId'])} AND published_at IS NOT NULL;
            """)
            if published != "1":
                return None
            facts = [row for row in stack.archive(order_id) if row["eventId"] == pending["eventId"]]
            return facts if facts else None
        except (DemoError, subprocess.TimeoutExpired):
            return None

    facts = wait_for("publisher restart and archive convergence", recovered, timeout=120)
    require(all(row["contractValid"] and row["routeValid"] and row["metadataValid"] and not row["conflict"] for row in facts),
            "recovered archive fact did not validate")
    _, state = request(base, "GET", "/orders/" + order_id, token=tokens["customer"])
    require(state["status"] == "DRAFT" and state["version"] == 1, "outbox replay changed order")
    require(stack.query("order", f"""
        SELECT count(*) FROM outbox_events WHERE aggregate_id={order}
          AND convert_from(event_bytes,'UTF8')::jsonb->>'eventType'='order.payment-requested';
        """) == "0", "draft produced payment during outage")
    return {
        "actorId": ids["customer"], "orderId": order_id, "correlationId": correlation,
        "state": state["status"], "version": state["version"], "eventId": pending["eventId"],
        "archive": [{"partition": row["record"]["partition"], "offset": row["record"]["offset"],
                     "topic": row["record"]["topic"]} for row in facts],
        "pendingBeforeRestart": True, "publishedAfterRestart": True, "paymentRequests": 0,
    }


def notification_recovery(stack, tokens, ids):
    outage = {}
    with ResumableStream(stack.base, tokens["customer"]) as stream:
        def before(order_id, assignment_id, delivery_id):
            wait_for("SSE pickup authorization before outage", lambda: next((
                frame for frame in stream.for_order(order_id)
                if frame["data"].get("status") == "READY_FOR_PICKUP"), None))
            outage.update({
                "orderId": order_id, "assignmentId": assignment_id, "deliveryId": delivery_id,
                "lastEventId": stream.disconnect(),
            })
            stack.stop_process("notification-service")

        def after(order_id):
            require("notification-service" not in stack.processes, "notification service unexpectedly running")
            terminal = stack.query("notification", f"""
                SELECT count(*) FROM notifications WHERE order_id={sql_id(order_id)}
                  AND source_type='order.progress-updated' AND payload->>'orderStatus'='DELIVERED';
            """)
            require(terminal == "0", "terminal notification was created during outage")
            outage["terminalNotificationsDuringOutage"] = int(terminal)
            stack.restart("notification")
            stream.connect()

        result = delivery_timeline(stack, tokens, ids, stream, True, 1, before, after)
        final_frames = [frame for frame in result["sse"] if frame["cursor"] > outage["lastEventId"]]
        require(final_frames and final_frames[-1]["data"]["status"] == "DELIVERED",
                "resumed stream missing terminal progress")
        outage["resumedFrames"] = final_frames
    return {"outage": outage, "timeline": result}


def run_live(directory):
    stack = LocalStack()
    failed = True
    try:
        stack.start()
        tokens, ids = register_accounts(stack)
        publish_catalog(stack, tokens["owner"])
        kafka = kafka_recovery(stack, tokens, ids)
        (directory / "kafka.json").write_text(json.dumps(kafka, indent=2))
        notification = notification_recovery(stack, tokens, ids)
        (directory / "notification.json").write_text(json.dumps(notification, indent=2))
        failed = False
    finally:
        stack.close(failed)
    return {"system:kafka": "kafka.json", "system:notification": "notification.json"}


def main():
    directory = evidence_directory()
    print(f"E02 evidence directory {directory}", file=sys.stderr)
    groups = {}
    for _, tests in CASES.values():
        for test in tests:
            module, name = test.split(":", 1)
            if module != "system":
                groups.setdefault(module, set()).add(name)
    artifacts = {}
    # B01's historical test accepts a broker override. Never send its synthetic
    # fixture events to the persistent Compose broker.
    broker = LocalStack()
    failed = True
    try:
        broker.start_broker_only()
        artifacts.update(execute_tests("user", groups.pop("user"), directory, {
            "MEALFLOW_TEST_KAFKA_BROKERS": "127.0.0.1:" + broker.config["KAFKA_PORT"],
        }))
        failed = False
    finally:
        broker.close(failed)
    for module, names in sorted(groups.items()):
        artifacts.update(execute_tests(module, names, directory))
    artifacts.update(run_live(directory))
    results = []
    for case, (observation, tests) in CASES.items():
        missing = [test for test in tests if test not in artifacts]
        require(not missing, f"{case} missing executable evidence: {missing}")
        results.append({
            "case": case, "status": "PASS" if tests else "DEFERRED_K03",
            "assertion": observation, "evidence": [{"check": test, "artifact": artifacts[test]} for test in tests],
        })
    output = {"acceptance": "E02-AC1", "cases": results, "evidenceDirectory": str(directory)}
    (directory / "results.json").write_text(json.dumps(output, indent=2))
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (DemoError, OSError, subprocess.TimeoutExpired) as exc:
        print(f"E02 failed: {exc}", file=sys.stderr)
        sys.exit(1)
