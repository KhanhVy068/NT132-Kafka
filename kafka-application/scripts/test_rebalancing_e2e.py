"""Live UC03 checks. Host Python, isolated Compose only."""
import subprocess
import time
from uuid import uuid4

from demo.rebalancing import Control, ROOT


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def show(label, s):
    print(label, s["updated_at"], s["group_state"], s["active_members"],
          [(p["consumer"], p["committed_offset"], p["log_end_offset"], p["lag"])
           for p in s["partitions"] or []],
          [c["assignment"] for c in s["consumers"]], flush=True)


def stable(s, n):
    rows = s["partitions"]
    return (s["active_members"] == n and s["group_state"] == ("STABLE" if n else "EMPTY")
            and rows and [p["partition"] for p in rows] == [0, 1]
            and len({p["consumer_id"] for p in rows if p["consumer_id"]}) == min(n, 2)
            and sum(c["member_status"] == "ACTIVE" and c["container_status"] == "RUNNING"
                    for c in s["consumers"]) == n
            and all((p["consumer"] in {c["name"] for c in s["consumers"]})
                    if n else p["consumer"] is None for p in rows))


def wait_for(control, label, n, condition=lambda s: True, timeout=110):
    deadline = time.monotonic()+timeout
    previous = None
    while time.monotonic() < deadline:
        s = control.status()
        state = s["group_state"], s["active_members"]
        if stable(s, n) and condition(s):
            show(label, s)
            return s
        if state != previous:
            show("poll", s)
            previous = state
        time.sleep(.25)
    raise TimeoutError(label)


def offsets(s):
    return [p["committed_offset"] for p in s["partitions"]]


def takeover(control, before, op, label):
    start = time.monotonic()
    control.action(op, "inventory-1")
    after = wait_for(control, label, 1)
    print(op, "request to stable seconds", round(time.monotonic()-start, 3), flush=True)
    check(all(p["consumer"] == "inventory-2" for p in after["partitions"]), "takeover")
    check(all(x <= y for x, y in zip(offsets(before), offsets(after))), "offset regression")
    return after


def load(control, case, n):
    rid = "RB-TEST-"+case+"-"+uuid4().hex[:12]
    before = wait_for(control, "baseline", n, lambda s: s["total_lag"] == 0)
    print("run", rid, flush=True)
    worker = subprocess.Popen([*control.compose, "run", "--rm", "-T", "--no-deps",
                               "--entrypoint", "python", "uc02", "-Bu", "-m", "scripts.rb_orders", rid],
                              cwd=ROOT)
    try:
        if n:
            busy = wait_for(control, "TC05 busy", 2, lambda s: (s["total_lag"] or 0) >= 50)
            one = takeover(control, busy, "stop", "TC05 takeover")
            wait_for(control, "TC05 progress", 1, lambda s: sum(offsets(s)) > sum(offsets(one)))
            control.action("start", "inventory-1")
        else:
            empty = wait_for(control, "TC06 buffered", 0, lambda s: s["total_lag"] == 100)
            check(offsets(before) == offsets(empty), "unexpected commits")
            control.scale(2)
        wait_for(control, "restored", 2)
        check(worker.wait(timeout=360) == 0, "business reconciliation failed")
        wait_for(control, "TC"+case+" drained", 2, lambda s: s["total_lag"] == 0)
    finally:
        if worker.poll() is None:
            control.scale(2)
            worker.wait(timeout=360)


def main():
    with Control("RB-TEST-"+uuid4().hex[:12]) as c:
        check(c.project.startswith("nt132-kafka-test-"), "isolated tests only")
        print("session", c.session, flush=True)
        check(list(c.containers()) == ["inventory-1"], "start with one Inventory")
        one = wait_for(c, "TC01", 1)
        try:
            c.scale(2)
            two = wait_for(c, "TC02", 2)
            takeover(c, two, "stop", "TC03")
            c.action("start", "inventory-1")
            wait_for(c, "TC04", 2)
            load(c, "05", 2)
            c.scale(0)
            load(c, "06", 0)
            c.scale(3)
            three = wait_for(c, "TC07", 3)
            check(any(not r["partitions"] for r in three["consumers"]), "missing spare")
            c.scale(2)
            for op in ("stop", "kill"):
                before = wait_for(c, "TC08 before", 2)
                takeover(c, before, op, "TC08 after")
                c.action("start", "inventory-1")
                wait_for(c, "TC08 back", 2)
        finally:
            if c.containers().get("inventory-1", {}).get("container_status") in ("STOPPED", "ERROR"):
                c.action("start", "inventory-1")
            c.scale(one["active_members"])
            wait_for(c, "original", 1)
        print("UC03 PASS")


if __name__ == "__main__":
    main()
