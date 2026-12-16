"""A dependency-free release smoke test for a running local stack."""
import argparse
import json
from pathlib import Path
import time
import uuid
from urllib.error import HTTPError
from urllib.request import Request, urlopen

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("base_url", nargs="?", default="http://127.0.0.1:8092")
parser.add_argument("--output", type=Path, help="Save the reconciled order as JSON on success")
args = parser.parse_args()
base = args.base_url.rstrip("/")
order_id = str(uuid.uuid4())
trace = "smoke-" + order_id
order = {"orderId": order_id, "sku": "MUG-07", "quantity": 2, "unitPriceCents": 1095}


def request(path, status, payload=None):
    headers = {"Content-Type": "application/json", "X-Correlation-Id": trace}
    req = Request(base + path, json.dumps(payload).encode() if payload else None, headers)
    try:
        response = urlopen(req, timeout=10)
    except HTTPError as exc:
        response = exc
    with response:
        raw = response.read().decode()
        if response.status != status:
            raise SystemExit(f"{path} returned {response.status}. Expected {status}. {raw[:500]}")
        return json.loads(raw)


def require(condition, message):
    if not condition:
        raise SystemExit(message)


require(request("/actuator/health", 200)["status"] == "UP", "Application is unhealthy")
accepted = request("/api/orders", 202, order)
require(all(accepted.get(k) == v for k, v in order.items()), "Accepted order does not match request")
require(accepted["correlationId"] == trace, "Trace lost on acceptance")
repeat = request("/api/orders", 200, order)
require(accepted == repeat, "Duplicate submission created another event")
request("/api/orders", 409, dict(order, quantity=3))
deadline = time.monotonic() + 35
while True:
    result = request("/api/orders/" + order_id, 200)
    if result["verdict"] not in ("PENDING", "OVERDUE") or time.monotonic() > deadline:
        break
    time.sleep(0.2)
require(result["verdict"] == "PASS", json.dumps(result, indent=2))
require(result["order"] == accepted, "Stored order changed after replay or conflict")
require(not result["issues"], "Unexpected discrepancies in a passing order")
for key in ("inventory", "payment"):
    require(result[key]["eventId"] == accepted["eventId"], "Wrong event in " + key)
    require(result[key]["correlationId"] == trace, "Wrong correlation in " + key)
require(result["payment"]["totalCents"] == 2190, "Wrong payment amount")
require(result["inventory"]["quantity"] == 2, "Wrong reserved quantity")
require(result["inventory"]["sku"] == order["sku"], "Wrong reserved SKU")
require(result["payment"]["status"] == "AUTHORIZED", "Payment was not authorized")
formatted = json.dumps(result, indent=2)
if args.output:
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(formatted + "\n", encoding="utf-8")
print(formatted)
print("PASS  Both ledgers match. Duplicate and conflicting requests behaved as expected.")
