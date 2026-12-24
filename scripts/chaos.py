"""Exercise only a dedicated, local Relay Compose project after make demo."""
import json
import os
from pathlib import Path
import re
import subprocess
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
import uuid


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def compose(*args):
    return subprocess.check_output(["docker", "compose", *args], text=True, timeout=60).strip()


def request(status, path, payload=None):
    url = "http://127.0.0.1:8092/api/orders" + path
    req = Request(url, json.dumps(payload).encode() if payload else None,
                  {"Content-Type": "application/json"})
    try:
        response = urlopen(req, timeout=10)
    except HTTPError as error:
        response = error
    with response:
        require(response.status == status, f"{path}: expected {status}, got {response.status}")
        return json.load(response)


def eventually(check, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.4)
    raise TimeoutError(f"{check.__name__} failed to converge in {seconds}s")


def sql(query):
    return int(compose("exec", "-T", "postgres", "psql", "-U", "lab", "-d", "postgres", "-Atc", query))


def run():
    project = os.getenv("COMPOSE_PROJECT_NAME", "")
    require(re.fullmatch(r"relay-chaos-[a-z0-9-]+", project), "Use a disposable relay-chaos-* project")
    require(compose("port", "app", "8092") == "127.0.0.1:8092", "Unexpected lab binding")
    key = str(uuid.uuid4())
    path = "/" + key
    order = dict(orderId=key, sku="LAB-10", quantity=2, unitPriceCents=450)
    where = f"WHERE order_id='{key}'"

    def partial():
        state = request(200, path)
        require(state["inventory"] is None, "Unexpected delivery during broker outage")
        if state["payment"] and sql(f"SELECT failures FROM outbox {where} AND lane='KAFKA'") > 0:
            require(state["issues"] == ["inventory.missing"], "Incorrect partial state")
            return state["payment"]

    try:
        compose("stop", "kafka")
        accepted = request(202, "", order)
        require(request(200, "", order) == accepted, "Duplicate changed event")
        payment = eventually(partial)
    finally:
        start = time.monotonic()
        compose("start", "kafka")

    def reconciled():
        state = request(200, path)
        if state["verdict"] in ("PENDING", "OVERDUE"):
            return None
        require(state["verdict"] in ("PASS", "LATE"), "Reconciliation failed")
        require(state["order"] == accepted and state["payment"] == payment, "Receipt changed")
        if sql(f"SELECT count(*) FROM outbox {where} AND sent_at IS NOT NULL") == 2:
            return state

    final = eventually(reconciled, 90)
    kafka_ms = round((time.monotonic() - start) * 1000)
    try:
        compose("stop", "mongo")
        error = request(503, path)
        require("Ledger unavailable" in error["detail"], "Unexpected database error")
    finally:
        start = time.monotonic()
        compose("start", "mongo")

    def restored():
        try:
            return request(200, path)
        except RuntimeError as exc:
            if "got 503" not in str(exc):
                raise

    require(eventually(restored) == final, "Database recovery changed the order")
    mongo_ms = round((time.monotonic() - start) * 1000)
    reserved = sql(f"SELECT count(*) FROM inventory {where}")
    paid = int(compose("exec", "-T", "mongo", "mongosh", "--quiet", "--norc", "lab", "--eval",
                       f"db.payments.countDocuments({{eventId:'{accepted['eventId']}'}})"))
    metrics = dict(orderId=key, kafkaRecoveryMs=kafka_ms, mongoRecoveryMs=mongo_ms,
                   verdict=final["verdict"], consistencyMs=final["latencyMs"],
                   missingEffects=sum(n == 0 for n in (reserved, paid)),
                   duplicateEffects=sum(max(n - 1, 0) for n in (reserved, paid)))
    print(json.dumps(metrics))
    Path("target/chaos.json").write_text(json.dumps(metrics, indent=2) + "\n")
    require(reserved == paid == 1, "Expected one receipt in each database")


if __name__ == "__main__":
    run()
