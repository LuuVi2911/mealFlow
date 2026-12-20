"""Shared public Gateway delivery flow and bounded evidence assertions."""
from collections import defaultdict
import json
import secrets
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

RESTAURANT = "00000000-0000-4000-8000-000000000301"
VEGGIE = "00000000-0000-4000-8000-000000000601"
RICE = "00000000-0000-4000-8000-000000000602"
OWNER = "00000000-0000-4000-8000-000000000101"
DRIVER_A = "00000000-0000-4000-8000-000000000201"
DRIVER_B = "00000000-0000-4000-8000-000000000202"


class DemoError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise DemoError(message)


def wait_for(label, check, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise DemoError(f"timed out waiting for {label}")
        time.sleep(0.2)


def request(base, method, path, *, token=None, body=None, key=None, correlation=None, expected=(200,), request_id=None):
    headers = {"Accept": "application/json"}
    if request_id:
        headers["X-Request-ID"] = request_id
    if token:
        headers["Authorization"] = "Bearer " + token
    if key:
        headers["Idempotency-Key"] = key
    if correlation:
        headers["X-Correlation-ID"] = correlation
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        response = urllib.request.urlopen(req, timeout=15)
    except urllib.error.HTTPError as error:
        response = error
    except OSError as error:
        raise DemoError(f"{method} {path}: transport error ({getattr(error, 'reason', error)})") from error
    with response:
        raw = response.read()
        try:
            result = json.loads(raw) if raw else None
        except (ValueError, UnicodeDecodeError):
            media = response.headers.get_content_type()
            raise DemoError(f"{method} {path}: HTTP {response.status}, invalid JSON ({media})") from None
        if response.status not in expected:
            code = result.get("error", {}).get("code") if isinstance(result, dict) else None
            raise DemoError(f"{method} {path}: HTTP {response.status} ({code})")
        return response.status, result


class Stream:
    def __init__(self, base, token, last=0):
        self.base = base
        self.token = token
        self.last = last
        self.ready = threading.Event()
        self.stopping = threading.Event()
        self.lock = threading.Lock()
        self.frames = []
        self.failure = None
        self.thread = threading.Thread(target=self.read, name="demo-customer-sse")

    def __enter__(self):
        self.thread.start()
        if not self.ready.wait(20):
            self.close()
            raise DemoError("SSE did not connect")
        if self.failure:
            self.close()
            raise DemoError(self.failure)
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self):
        self.stopping.set()
        self.thread.join(25)
        require(not self.thread.is_alive(), "SSE reader did not stop")

    def read(self):
        req = urllib.request.Request(self.base + "/notifications/stream", headers={
            "Authorization": "Bearer " + self.token,
            "Last-Event-ID": str(self.last), "Accept": "text/event-stream",
        })
        try:
            with urllib.request.urlopen(req, timeout=20) as response:
                require(response.status == 200 and "text/event-stream" in response.headers.get("Content-Type", ""),
                        "SSE response was not a stream")
                self.ready.set()
                frame = {}
                while not self.stopping.is_set():
                    line = response.readline()
                    if not line:
                        raise DemoError("SSE stream disconnected")
                    text = line.decode().rstrip("\r\n")
                    if not text:
                        if "id" in frame and "data" in frame:
                            cursor = int(frame["id"])
                            require(cursor > self.last, "SSE cursor did not increase")
                            self.last = cursor
                            with self.lock:
                                self.frames.append({
                                    "cursor": cursor, "event": frame.get("event"),
                                    "data": json.loads(frame["data"]),
                                })
                        frame = {}
                    elif not text.startswith(":") and ":" in text:
                        field, value = text.split(":", 1)
                        frame[field] = value.lstrip()
        except (OSError, ValueError, DemoError) as error:
            if not self.stopping.is_set():
                self.failure = f"SSE failed: {type(error).__name__}"
        finally:
            self.ready.set()

    def for_order(self, order_id):
        if self.failure:
            raise DemoError(self.failure)
        with self.lock:
            return [frame for frame in self.frames if frame["data"].get("orderId") == order_id]


def register_accounts(stack):
    tokens, ids = {}, {}
    password = secrets.token_hex(24)
    actors = (
        ("customer", None, "CUSTOMER", None),
        ("owner", "OWNER", "RESTAURANT_OWNER", OWNER),
        ("driver_a", "DRIVER_A", "DRIVER", DRIVER_A),
        ("driver_b", "DRIVER_B", "DRIVER", DRIVER_B),
    )
    for name, invitation, role, seeded_id in actors:
        credentials = {"email": f"{name}@demo.example.test", "password": password}
        registration = dict(credentials)
        if invitation:
            registration["invitationToken"] = stack.invitations[invitation]
        _, result = request(stack.base, "POST", "/auth/register", body=registration, expected=(201,))
        require(result["role"] == role and (seeded_id is None or result["id"] == seeded_id),
                f"{name} registration role or identity mismatch")
        ids[name] = result["id"]
        _, login = request(stack.base, "POST", "/auth/login", body=credentials)
        tokens[name] = login["accessToken"]
    return tokens, ids


def search_food(stack, food_id, expected_popularity):
    name = "Rice Bowl" if food_id == RICE else "Veggie Bowl"
    path = "/search?" + urllib.parse.urlencode({"q": name, "restaurantId": RESTAURANT})

    def ready():
        status, page = request(stack.base, "GET", path, expected=(200, 502, 503, 504))
        if status != 200:
            return None
        for item in page["items"]:
            if item["foodId"] == food_id and item["popularity"] == expected_popularity:
                return item
        return None

    return wait_for(f"Search {name} popularity {expected_popularity}", ready, timeout=120)


def publish_catalog(stack, owner):
    # The R01 static seed creates source rows; real owner changes publish R02 facts.
    path = f"/owner/restaurants/{RESTAURANT}"
    request(stack.base, "PATCH", path, token=owner,
            body={"expectedVersion": 1, "description": "Synthetic success demo kitchen"})
    for food_id, description in ((VEGGIE, "Synthetic fresh vegetables"), (RICE, "Synthetic warm rice")):
        request(stack.base, "PATCH", path + "/foods/" + food_id, token=owner,
                body={"expectedVersion": 1, "description": description})
        search_food(stack, food_id, 0)


def sql_id(value):
    return "'" + str(uuid.UUID(value)) + "'::uuid"


def verify_durable(stack, order_id, assignment_id, delivery_id, customer_id):
    order = sql_id(order_id)
    assignment = sql_id(assignment_id)
    delivery = sql_id(delivery_id)
    customer = sql_id(customer_id)

    def verify():
        driver = json.loads(stack.query("delivery", f"""
            SELECT json_build_object('status', status, 'offer',current_offer_id,
                'active', (SELECT count(*) FROM assignments WHERE driver_id={sql_id(DRIVER_B)} AND released_at IS NULL))
            FROM driver_availability WHERE driver_id={sql_id(DRIVER_B)};
        """))
        counts = json.loads(stack.query("delivery", f"""
            SELECT json_build_object(
                'deliveries',(SELECT count(*) FROM deliveries WHERE id={delivery} AND order_id={order} AND status='DELIVERED'),
                'assignments',(SELECT count(*) FROM assignments WHERE id={assignment} AND delivery_id={delivery} AND driver_id={sql_id(DRIVER_B)} AND released_at IS NOT NULL),
                'declines',(SELECT count(*) FROM delivery_offers WHERE delivery_id={delivery} AND driver_id={sql_id(DRIVER_A)} AND status='DECLINED'),
                'accepts',(SELECT count(*) FROM delivery_offers WHERE delivery_id={delivery} AND driver_id={sql_id(DRIVER_B)} AND status='ACCEPTED'),
                'grants',(SELECT count(*) FROM pickup_permissions WHERE assignment_id={assignment})
            );
        """))
        payment = int(stack.query("payment", f"SELECT count(*) FROM payments WHERE order_id={order};"))
        kitchen = int(stack.query("restaurant", f"SELECT count(*) FROM restaurant_orders WHERE order_id={order} AND status='READY';"))
        notification = int(stack.query("notification", f"""
            SELECT count(*) FROM notifications n JOIN notification_deliveries d ON d.notification_id=n.id
            WHERE n.order_id={order} AND n.recipient_id={customer}
                AND n.source_type='order.progress-updated' AND n.payload->>'orderStatus'='DELIVERED' AND d.status='SUCCEEDED';
        """))
        if driver != {"status": "AVAILABLE", "offer": None, "active": 0}:
            return None
        if counts != {"deliveries": 1, "assignments": 1, "declines": 1, "accepts": 1, "grants": 1}:
            return None
        if payment != 1 or kitchen != 1 or notification != 1:
            return None
        return {**counts, "driver": driver, "payments": payment, "tickets": kitchen, "notificationDelivered": notification}

    return wait_for("durable fulfilment and notification", verify)


def verify_archive(stack, order_id, correlation, final_version):
    required = (
        "order.payment-requested", "payment.authorized", "order.restaurant-requested",
        "restaurant.ticket-created", "restaurant.order-accepted", "restaurant.preparation-started",
        "restaurant.food-ready", "order.delivery-requested", "delivery.driver-assigned",
        "order.pickup-authorized", "delivery.order-picked-up", "delivery.started",
        "delivery.completed", "order.delivered",
    )

    def verify():
        rows = stack.archive(order_id)
        unique = defaultdict(dict)
        for row in rows:
            require(row["contractValid"] and row["routeValid"] and row["metadataValid"] and not row["conflict"],
                    "archive contained invalid or conflicting workflow event")
            require(row["orderId"] == order_id and row["correlationId"] == correlation,
                    "archive workflow identity mismatch")
            unique[row["eventType"]][row["eventId"]] = row
        if any(len(unique[kind]) < 1 for kind in required):
            return None
        require(all(len(unique[kind]) == 1 for kind in required), "duplicate logical workflow event")
        if len(unique["delivery.offer-created"]) < 2:
            return None
        require(len(unique["delivery.offer-created"]) == 2, "unexpected offer count")
        progress = unique["order.progress-updated"]
        if len(progress) < final_version:
            return None
        require(sorted(row["aggregateVersion"] for row in progress.values()) == list(range(1, final_version + 1)),
                "archive progress versions are incomplete or duplicated")
        return [{
            "event": kind, "eventId": event["eventId"], "topic": event["record"]["topic"],
            "partition": event["record"]["partition"], "offset": event["record"]["offset"],
            "aggregateVersion": event["aggregateVersion"],
        } for kind in (*required, "delivery.offer-created", "order.progress-updated") for event in unique[kind].values()]

    return wait_for("archive convergence", verify)


def delivery_timeline(stack, tokens, ids, stream, food_first, popularity,
                      before_driver_actions=None, after_driver_actions=None, checkout_operation=None):
    customer, owner, driver_a, driver_b = (tokens[name] for name in ("customer", "owner", "driver_a", "driver_b"))
    base = stack.base
    correlation = str(uuid.uuid4())
    # Reset via the real availability API, then A becomes available first.
    for token in (driver_a, driver_b):
        request(base, "PUT", "/driver/availability", token=token, body={"status": "OFFLINE"})
    for token in (driver_a, driver_b):
        request(base, "PUT", "/driver/availability", token=token, body={"status": "AVAILABLE"})
    _, draft = request(base, "POST", "/orders", token=customer, correlation=correlation, expected=(201,),
                       body={"restaurantId": RESTAURANT, "items": [{"foodId": VEGGIE, "quantity": 2, "optionIds": []}],
                             "delivery": {"method": "HOME_DELIVERY", "destinationId": "HOME_02"}})
    order_id = draft["orderId"]
    print(f"Started {'food-first' if food_first else 'assignment-first'} order {order_id}", file=sys.stderr)
    require(draft["status"] == "DRAFT" and draft["version"] == 1, "draft creation failed")
    order_path = "/orders/" + order_id
    _, edited = request(base, "PATCH", order_path, token=customer, correlation=correlation,
                        body={"expectedVersion": draft["version"], "items": [{"foodId": RICE, "quantity": 1, "optionIds": []}]})
    require(edited["version"] == 2 and edited["expiresAt"] == draft["expiresAt"], "edit changed expiry or version")
    _, quote = request(base, "POST", order_path + "/quote", token=customer, correlation=correlation)
    require(quote["draftVersion"] == edited["version"] and quote["subtotalMinor"] == 1200
            and quote["deliveryFeeMinor"] == 450 and quote["totalMinor"] == 1650 and quote["currency"] == "EUR",
            f"unexpected authoritative quote on {order_id}")
    checkout = {"quoteId": quote["quoteId"], "expectedVersion": quote["draftVersion"]}
    key = str(uuid.uuid4())
    if checkout_operation is None:
        _, paid = request(base, "POST", order_path + "/checkout", token=customer, body=checkout,
                          key=key, correlation=correlation)
        _, replay = request(base, "POST", order_path + "/checkout", token=customer, body=checkout,
                            key=key, correlation=correlation)
    else:
        paid, replay = checkout_operation(order_path, customer, checkout, key, correlation)
    require(paid == replay and paid["status"] == "PAYMENT_PENDING" and paid["orderId"] == order_id,
            "checkout retry changed committed result")

    def state():
        return request(base, "GET", order_path, token=customer)[1]

    def wait_state(label, predicate):
        def check():
            result = state()
            return result if predicate(result) else None
        return wait_for(label, check)

    ticket_path = f"/owner/restaurants/{RESTAURANT}/orders"

    def ticket():
        _, page = request(base, "GET", ticket_path, token=owner)
        return next((row for row in page["orders"] if row["orderId"] == order_id), None)

    ticket_row = wait_for("kitchen ticket", ticket)
    require(ticket_row["status"] == "PENDING", "ticket opened in wrong state")

    def kitchen(action):
        return request(base, "POST", f"{ticket_path}/{order_id}/{action}", token=owner,
                       key=str(uuid.uuid4()))[1]

    require(kitchen("accept")["status"] == "ACCEPTED", "kitchen accept failed")
    if food_first:
        require(kitchen("start-preparation")["status"] == "PREPARING", "preparation failed")
        require(kitchen("ready")["status"] == "READY", "ready failed")
        ready = wait_state("Order food ready before assignment", lambda row: row.get("kitchenStatus") == "READY")
        require(ready.get("deliveryStatus") != "DRIVER_ASSIGNED", "driver was assigned before acceptance")

    def offer(token, label):
        def check():
            _, offers = request(base, "GET", "/driver/offers", token=token)
            return offers[0] if offers else None
        return wait_for(label, check, timeout=25)

    first = offer(driver_a, "driver A offer")
    _, decline = request(base, "POST", f"/driver/offers/{first['offerId']}/decline",
                         token=driver_a, key=str(uuid.uuid4()))
    require(decline["status"] == "DECLINED", "driver A did not decline")
    second = offer(driver_b, "driver B offer")
    _, accepted = request(base, "POST", f"/driver/offers/{second['offerId']}/accept",
                          token=driver_b, key=str(uuid.uuid4()))
    require(accepted["status"] == "ACCEPTED" and accepted["deliveryId"] == decline["deliveryId"],
            "driver B did not accept the same delivery")
    assignment_id, delivery_id = accepted["assignmentId"], accepted["deliveryId"]
    assigned = wait_state("Order assignment", lambda row: row.get("deliveryStatus") == "DRIVER_ASSIGNED")
    if not food_first:
        require(assigned.get("kitchenStatus") != "READY", "kitchen ready before assignment")
        require(kitchen("start-preparation")["status"] == "PREPARING", "preparation failed")
        require(kitchen("ready")["status"] == "READY", "ready failed")
    wait_state("pickup authorization state", lambda row: row["status"] == "READY_FOR_PICKUP")

    def granted():
        status, view = request(base, "GET", "/driver/delivery", token=driver_b, expected=(200, 404, 503))
        return view if status == 200 and view["pickupAuthorized"] and view["assignmentId"] == assignment_id else None

    view = wait_for("assignment pickup grant", granted)
    require(view["orderId"] == order_id, "assignment refers to wrong order")
    if before_driver_actions:
        before_driver_actions(order_id, assignment_id, delivery_id)
    for action, expected_state in (("pickup", "PICKED_UP"), ("start", "DELIVERING"), ("complete", "DELIVERED")):
        _, result = request(base, "POST", f"/driver/deliveries/{delivery_id}/{action}", token=driver_b,
                            key=str(uuid.uuid4()))
        require(result["status"] == expected_state, f"driver {action} failed")
        wait_state("Order " + expected_state, lambda row, status=expected_state: row["status"] == status)
    final = state()
    if after_driver_actions:
        after_driver_actions(order_id)
    _, response = request(base, "GET", order_path + "/history", token=customer)
    history = response["history"]
    ready_version = next(row["version"] for row in history if row.get("kitchenStatus") == "READY")
    assigned_version = next(row["version"] for row in history if row.get("deliveryStatus") == "DRIVER_ASSIGNED")
    require((ready_version < assigned_version) == food_first and ready_version != assigned_version,
            "history does not contain requested transition ordering")
    require(history[-1]["status"] == "DELIVERED", "history lacks terminal delivery")
    require([row["version"] for row in history] == list(range(1, final["version"] + 1)),
            "order history versions are incomplete or duplicated")

    def stream_complete():
        frames = stream.for_order(order_id)
        return frames if any(row["data"].get("status") == "DELIVERED" for row in frames) else None

    frames = wait_for("customer SSE DELIVERED", stream_complete)
    require(any(row["data"].get("kitchenStatus") == "READY" for row in frames)
            and any(row["data"].get("deliveryStatus") == "DRIVER_ASSIGNED" for row in frames),
            "SSE lacks readiness or assignment")
    require([row["data"]["orderVersion"] for row in frames] == list(range(1, final["version"] + 1)),
            "successful workflow SSE progress versions are incomplete or duplicated")
    durable = verify_durable(stack, order_id, assignment_id, delivery_id, ids["customer"])
    archive = verify_archive(stack, order_id, correlation, final["version"])
    item = search_food(stack, RICE, popularity)
    print(f"Verified order {order_id}, popularity {popularity}", file=sys.stderr)
    return {
        "sequence": "food-first" if food_first else "assignment-first",
        "orderId": order_id, "correlationId": correlation, "customerId": ids["customer"],
        "ticketId": ticket_row["ticketId"], "deliveryId": delivery_id, "assignmentId": assignment_id,
        "checkout": paid, "finalVersion": final["version"], "finalStatus": final["status"],
        "readyVersion": ready_version, "assignedVersion": assigned_version,
        "history": history, "sse": frames, "archive": archive, "durable": durable,
        "search": {"foodId": item["foodId"], "popularity": item["popularity"]},
    }


def run_success(stack):
    tokens, ids = register_accounts(stack)
    publish_catalog(stack, tokens["owner"])
    with Stream(stack.base, tokens["customer"]) as stream:
        return [
            delivery_timeline(stack, tokens, ids, stream, food_first=True, popularity=1),
            delivery_timeline(stack, tokens, ids, stream, food_first=False, popularity=2),
        ]
