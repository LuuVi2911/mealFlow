"""Exercise both real delivery timelines and their recipient streams for X04."""
from contextlib import ExitStack
import json

from demo_local import LocalStack
from demo_workflow import (
    Stream, delivery_timeline, publish_catalog, register_accounts,
    request, require, sql_id, wait_for,
)

STATUS = "delivery.driver-status-changed"


def frames(stream):
    require(not stream.failure, stream.failure or "SSE failed")
    with stream.lock:
        return list(stream.frames)


def verify(stack):
    tokens, ids = register_accounts(stack)
    publish_catalog(stack, tokens["owner"])
    with ExitStack() as streams:
        customer = streams.enter_context(Stream(stack.base, tokens["customer"]))
        drivers = {
            name: streams.enter_context(Stream(stack.base, tokens[name]))
            for name in ("driver_a", "driver_b")
        }
        orders = [
            delivery_timeline(stack, tokens, ids, customer, food_first=first, popularity=i)
            for i, first in enumerate((True, False), 1)
        ]
        for name, stream in drivers.items():
            _, current = request(stack.base, "GET", "/driver/availability", token=tokens[name])

            def caught_up():
                snapshots = [frame for frame in frames(stream) if frame["event"] == STATUS]
                return snapshots if snapshots and snapshots[-1]["data"]["version"] == current["version"] else None

            snapshots = wait_for("driver status after release", caught_up)
            statuses = [frame["data"] for frame in snapshots]
            stored = json.loads(stack.query("delivery", f"""
                SELECT json_agg(json_build_object('version',aggregate_version,
                    'status',convert_from(event_bytes,'UTF8')::jsonb->'payload'->>'status')
                    ORDER BY aggregate_version)
                FROM outbox_events WHERE aggregate_kind='driver' AND aggregate_id={sql_id(ids[name])}
            """))
            require(statuses == stored, "driver stream diverged from its own outbox")
            require(statuses[-1]["status"] == current["status"], "driver stream diverged from primary")
            console = streams.enter_context(Stream(stack.base, tokens[name], last=snapshots[-1]["cursor"] - 1))
            require(wait_for("driver reconnect replay", lambda: frames(console))[0] == snapshots[-1],
                    "reconnect lost final status")
        require(all(frame["event"] != STATUS for frame in frames(customer)), "customer received driver status")
        return {"acceptance": "X04-AC1", "orders": [order["orderId"] for order in orders]}


def main():
    stack = LocalStack()
    failed = True
    try:
        stack.start()
        evidence = verify(stack)
        failed = False
    finally:
        stack.close(failed)
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
