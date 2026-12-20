"""Live checks on isolated test projects only. Run with python -m dashboard.backend.verify_multi."""
import json
import time
from uuid import uuid4
from fastapi.testclient import TestClient
from . import bridge as b
from .main import app


def main(uc04_only=False):
    client = TestClient(app)

    def api(path, body=None):
        r = client.request("GET" if body is None else "POST", "/api/v1/"+path, json=body)
        assert r.is_success, (path, r.status_code, r.text[:130])
        return r.json()

    if not b.PROJECT.startswith("nt132-kafka-test-"):
        raise RuntimeError("Use an isolated test project")
    active = {s["name"] for s in api("services") if s["state"] == "running"}
    assert {"inventory-1", "payment-1", "notification-1"} <= active
    prefix = "MULTI-"+uuid4().hex[:10]
    items = [dict(product_id=f"{prefix}-{n}", quantity=n) for n in range(1, 6)]
    setup = """import sys,json
from services.inventory import database, product_service
with database.get_connection() as db:
    for item in json.load(sys.stdin):
        assert product_service.create_product(db,item["product_id"],40)
"""
    b.call(b.TOOLS+["--entrypoint","python","uc02","-B","-c",setup], json.dumps(items))
    def normal():
        data = api("replay/orders", dict(items=items))
        assert data["phase"] == "NORMAL_DONE" and data["synced"]
        assert all(r["stock_view"] == r["source"] and r["kafka"]["event_id"]
                   in data["processed_events"] for r in data["items"])
        return data

    first, second = normal(), normal()
    assert first["session_id"] != second["session_id"]
    assert first["parent_order_id"] != second["parent_order_id"]
    assert [r["stock_view"] for r in first["items"]] == [r["snapshot"] for r in second["items"]]
    print("Two normal baskets PASS", flush=True)
    session = "replay/sessions/"+api("replay/sessions", {})["session_id"]
    print(prefix, session, flush=True)
    faulty = api(session+"/orders", dict(items=items))
    assert [r["stock_view"] for r in second["items"]] == [r["snapshot"] for r in faulty["items"]]
    parts = [r["kafka"]["partition"] for r in faulty["items"]]
    assert len(set(parts)) > 1 and len(parts) > len(set(parts)), parts
    assert all(not r["synced"] for r in faulty["items"])
    print("fault", parts, faulty["offsets"], flush=True)
    off = api(session+"/fault-off", {})
    assert not off["synced"] and [r["stock_view"] for r in off["items"]] == [
        r["stock_view"] for r in faulty["items"]]
    prepared = api(session+"/prepare", {})
    assert not prepared["processed_events"] and all(r["stock_view"] == r["snapshot"] for r in prepared["items"])
    api(session+"/reset-offset", {})
    result = api(session+"/replay", {})
    assert result["synced"] and len(result["processed_events"]) == len(items)
    assert api(session)["synced"] and api(session+"/history")[-1]["result"]["synced"]
    after = normal()
    assert [r["stock_view"] for r in result["items"]] == [r["snapshot"] for r in after["items"]]
    assert any(h["result"].get("synced") for h in api(session+"/history"))
    print("UC04 PASS", flush=True)
    if uc04_only:
        return

    def order(outcome, lines):
        obj = api("distribution/orders", dict(items=lines, payment_result=outcome))
        path = "distribution/orders/"+obj["parent_order_id"]
        print(path, flush=True)
        return path

    def wait(path, condition):
        end = time.monotonic()+100
        while time.monotonic() < end:
            data = api(path)
            if condition(data["items"]):
                print(data["status"], [(x["payment"], x["inventory"], x["notification"])
                                      for x in data["items"]], flush=True)
                return data
            time.sleep(.5)
        raise TimeoutError(path)

    def service(name, op):
        api("services/"+name+"-1/"+op, {})

    lines = items[:3]
    try:
        service("notification", "stop")
        path = order("success", lines+[dict(items[-1], quantity=500)])
        pending = wait(path, lambda rows: all(x["inventory"] == "SUCCESS" and x["notification"] == "WAIT"
                                              for x in rows[:-1]) and rows[-1]["status"] == "REJECTED")
        assert pending["status"] == "WAIT"
    finally:
        service("notification", "start")
    assert wait(path, lambda rows: all(x["status"] == "SUCCESS" for x in rows[:-1]))["status"] == "PARTIAL"
    try:
        try:
            service("payment", "stop")
            path = order("failure", lines)
            wait(path, lambda rows: all(x.get("reservation") == "RESERVED" for x in rows))
            service("inventory", "stop")
        finally:
            service("payment", "start")
        wait(path, lambda rows: all(x["notification"] == "SUCCESS" and x["inventory"] == "WAIT"
                                    and x["payment"] == "FAILURE" for x in rows))
    finally:
        service("inventory", "start")
    final = wait(path, lambda rows: all(x["inventory"] == "RELEASED" for x in rows))
    assert final["status"] == "FAILURE" and api(path+"/history")[-1]["result"] == final
    print("UC05 PASS")


if __name__ == "__main__":
    main()
