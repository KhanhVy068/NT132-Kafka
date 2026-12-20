"""Run inside the Compose network, including when Inventory has zero replicas."""
import json
import sys

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

from config.kafka_config import GROUP_INVENTORY as GROUP, BOOTSTRAP_SERVERS
from config.topics import TOPIC_ORDERS as ORDERS, TOPIC_PAYMENTS_RESULTS as PAYMENTS
from load_testing.flash_sale_metrics import partition_stats
from services.inventory.database import get_connection
from services.inventory.telemetry import event, now, save

TOPICS = (ORDERS, PAYMENTS)


def sample(admin):
    result = dict(group_id=GROUP, group_state="UNKNOWN", active_members=None, members=None,
                  partitions=None, total_lag=None, topics=dict.fromkeys(TOPICS), updated_at=now())
    try:
        group = admin.describe_consumer_groups([GROUP], request_timeout=3)[GROUP].result(4)
        members = []
        for member in group.members:
            parts = member.assignment.topic_partitions if member.assignment else []
            assignment = {t: sorted(p.partition for p in parts if p.topic == t) for t in TOPICS}
            members.append(dict(member_id=member.member_id, client_id=member.client_id,
                                host=member.host, assignment=assignment))
        result.update(group_state=group.state.name, active_members=len(members), members=members)
        metadata = admin.list_topics(timeout=3).topics
        parts = [TopicPartition(t, p) for t in TOPICS if t in metadata and not metadata[t].error
                 for p in metadata[t].partitions]
        if not parts:
            return result
        low = admin.list_offsets({p: OffsetSpec.earliest() for p in parts}, request_timeout=3)
        committed = admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(GROUP, parts)], request_timeout=3)[GROUP].result(4)
        high = admin.list_offsets({p: OffsetSpec.latest() for p in parts}, request_timeout=3)
        for t in TOPICS:
            bounds = {p.partition: (low[p].result(4).offset, high[p].result(4).offset)
                      for p in parts if p.topic == t}
            if not bounds:
                continue
            offsets = {p.partition: p.offset for p in committed.topic_partitions
                       if p.topic == t and not p.error}
            owners = {p: m["member_id"] for m in members for p in m["assignment"][t]}
            stats = partition_stats(bounds, offsets, owners, {}, group.state.name)
            for row in stats["partitions"]:
                row.pop("sent")
                row.update(topic=t, status="TRANSITION" if group.state.name not in ("STABLE", "EMPTY")
                           else "ASSIGNED" if row["consumer_id"] else "UNASSIGNED")
            result["topics"][t] = stats
            if t == ORDERS:
                result.update(partitions=stats["partitions"], total_lag=stats["consumer_lag"])
    except Exception as exc:
        result["kafka_error"] = type(exc).__name__
    return result


def changes(old, new, session):
    def members(s):
        return {m["member_id"]: m for m in s["members"]}

    before, after = members(old), members(new)
    for kind, a, b in (("LEFT", before, after), ("JOINED", after, before)):
        for mid in a.keys() - b.keys():
            yield event(session, "admin", kind, f"Member {kind}", mid, a[mid]["client_id"],
                        before=before.get(mid, {}).get("assignment"),
                        after=after.get(mid, {}).get("assignment"))
    for t in TOPICS:
        previous = {p: mid for mid, m in before.items() for p in m["assignment"][t]}
        for mid, m in after.items():
            assigned = m["assignment"][t]
            moved = [p for p in assigned if p in previous and previous[p] != mid]
            if moved:
                yield event(session, "admin", "TAKEOVER", f"{t} ownership changed",
                            mid, m["client_id"], t, moved,
                            {str(p): previous[p] for p in moved}, {str(p): mid for p in moved})
    if before != after or old["group_state"] != new["group_state"]:
        yield event(session, "admin", new["group_state"], "Observed group state",
                    before=before, after=after)


def enrich(db, data, containers):
    by_client = {m["client_id"]: m for m in data["members"] or []}
    names = {}
    for c in containers:
        client = c["client_id"]
        member = by_client.get(client)
        active = c["container_status"] == "RUNNING"
        last = db.execute("""SELECT payload->>'event_type' AS kind FROM rebalance_events
            WHERE payload->>'client_id'=%s AND observed_at >= %s
            AND payload->>'event_type' IN ('CONNECTED','NO_BROKER','ERROR','STARTED','STOPPING','STOPPED')
            ORDER BY id DESC LIMIT 1""", (client, c["started"])).fetchone() if active else None
        kind = last["kind"] if last else None
        c.update(process_status=kind if active and kind in ("STOPPING", "STOPPED", "ERROR")
                 else c["container_status"],
                 connection="OFFLINE" if not active else kind if kind in ("CONNECTED","NO_BROKER")
                 else "UNKNOWN", last_signal=kind,
                 member_status="ACTIVE" if member else "UNKNOWN" if data["members"] is None else "ABSENT",
                 member_id=member["member_id"] if member else None,
                 partitions=member["assignment"][ORDERS] if member else None,
                 assignment=member["assignment"] if member else None)
        if member:
            names[member["member_id"]] = c["name"]
    for stats in data["topics"].values():
        if stats:
            for row in stats["partitions"]:
                row["consumer"] = names.get(row["consumer_id"], row["consumer_id"])
    data["consumers"] = containers


def serve():
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})
    old = None
    transitional = None
    with get_connection() as db:
        for line in sys.stdin:
            req = json.loads(line)
            session = req["session"]
            if req["op"] == "history":
                result = [r["payload"] for r in db.execute("""SELECT payload FROM rebalance_events
                    WHERE (%s::text IS NULL OR payload->>'session_id'=%s)
                    ORDER BY id DESC LIMIT %s""", (session, session, req["limit"]))]
            elif req["op"] == "status":
                result = sample(admin)
                enrich(db, result, req["containers"])
                state = result["group_state"]
                if state in ("STABLE", "EMPTY"):
                    if old:
                        for row in changes(old, result, session):
                            if transitional and row["event_type"] == state:
                                continue
                            save(db, row)
                    if not old or transitional:
                        save(db, event(session, "admin", state, "Group observed",
                                       after=result["members"]))
                    old, transitional = result, None
                elif state != transitional:
                    save(db, event(session, "admin", state, "Group sample", after=result["members"]))
                    transitional = state
                result["session_id"] = session
            elif req["op"] == "docker":
                result = event(session, "docker", req["state"], f"Container exit code {req['code']}",
                               req["name"], req["client"])
                save(db, result)
            else:
                result = event(session, "user", "REQUEST", req["action"], req.get("name"),
                               req.get("client"))
                save(db, result)
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    serve()
