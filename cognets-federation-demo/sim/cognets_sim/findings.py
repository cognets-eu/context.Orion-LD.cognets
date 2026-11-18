"""Reproducers for the Orion-LD issues found while building this demo.

`./swarmctl findings` runs each one against the running demo and prints REPRODUCED /
NOT REPRODUCED with the evidence. Needs a founded swarm. Everything a reproducer
creates (FindingProbe entities, temporary subscriptions/registrations) is removed.
The ids (F-A ...) match the README, section "Findings".
"""

import datetime
import json
import time
import uuid

import requests

from . import ngsild
from .ngsild import now_iso, prop, val

FINDINGS_BROKER = "http://findings-broker:1026"   # started with -noNotifyFalseUpdate
SINK = "http://testpeer:8080"                      # counts notifications per path
BLACKHOLE = "http://testpeer:1026"                 # accepts connections, never answers

results = []


def report(fid, title, reproduced, evidence, impact):
    results.append((fid, title, reproduced))
    print(f"\n[{fid}] {title}\n      {'REPRODUCED' if reproduced else 'NOT REPRODUCED'}: {evidence}\n      impact: {impact}")


def sink_count(path):
    return requests.get(f"{SINK}/count/{path}", timeout=3).json()["count"]


def iso_in(seconds):
    t = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=seconds)
    return t.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def churn(b, seconds):
    """Allocate and free cache items for a while, so freed memory gets reused (that is what turns a
    use-after-free into a crash; without it the freed item usually stays readable)."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < seconds:
        tag = uuid.uuid4().hex[:8]
        try:
            b.create_subscription({"id": f"urn:ngsi-ld:Subscription:churn:{tag}", "type": "Subscription",
                                   "entities": [{"type": "Churn"}], "notification": {"endpoint": {"uri": f"{SINK}/churn"}}})
            b.create_registration({"id": f"urn:ngsi-ld:ContextSourceRegistration:churn:{tag}",
                                   "type": "ContextSourceRegistration", "information": [{"entities": [{"type": "Churn"}]}],
                                   "endpoint": SINK, "mode": "inclusive", "operations": ["retrieveOps"]})
            b.delete_subscription(f"urn:ngsi-ld:Subscription:churn:{tag}")
            b.delete_registration(f"urn:ngsi-ld:ContextSourceRegistration:churn:{tag}")
        except ngsild.BrokerError:
            return


def crash_trial(b, two_phase):
    """Subscription -> blackhole, 5 notifications left waiting, then remove it. True if the broker restarted."""
    t0 = time.monotonic()
    sid = f"urn:ngsi-ld:Subscription:finding:fn-{uuid.uuid4().hex[:6]}"
    b.create_subscription({"id": sid, "type": "Subscription", "entities": [{"type": "FindingProbe"}],
                           "notification": {"endpoint": {"uri": f"{BLACKHOLE}/ngsi-ld/ex/v1/notify"}}})
    for i in range(5):
        b.upsert([{"id": "urn:ngsi-ld:FindingProbe:fn", "type": "FindingProbe", "nonce": prop(time.time())}])
        time.sleep(0.1)
    try:
        if two_phase:
            b.patch_subscription(sid, {"isActive": False})
            churn(b, 7)
        b.delete_subscription(sid)
        churn(b, 6)
    except ngsild.BrokerError:
        pass
    up = None
    for _ in range(60):  # wait until it answers again (Docker restarts it after a crash)
        up = b.uptime_s()
        if up is not None:
            break
        time.sleep(0.5)
    try:
        b.delete_entity("urn:ngsi-ld:FindingProbe:fn")
    except ngsild.BrokerError:
        pass
    return up is None or up + 2 < time.monotonic() - t0  # uptime has 1 s resolution: allow a margin


def swarm_roles(cfg):
    for d in cfg.devices:
        try:
            s = requests.get(d.agent + "/state", timeout=(0.4, 0.8)).json()
        except (requests.RequestException, ValueError):
            continue
        if s.get("role") == "leader":
            return s["leader"], s.get("replica"), s.get("members")
    return None, None, None


def run(cfg):
    leader, replica, members = swarm_roles(cfg)
    if not leader:
        print("Found the swarm first: ./swarmctl found --leader dev1 --replica dev2")
        return 1
    ctx = cfg.context_url
    lap = ngsild.Broker("laptop-broker", cfg.laptop_broker, ctx, timeout=(1, 20))
    fb = ngsild.Broker("findings-broker", FINDINGS_BROKER, ctx, timeout=(1, 20))
    ldm = ngsild.Broker(f"{leader}-ddm", cfg.device(leader).ddm, ctx, timeout=(1, 20))
    member = next((m for m in members if m != leader), leader)
    mnds = ngsild.Broker(f"{member}-nds", cfg.device(member).nds, ctx)
    version = requests.get(cfg.laptop_broker + "/ngsi-ld/ex/v1/version", timeout=3).json().get("Orion-LD version")
    print(f"Orion-LD findings - broker version {version}; swarm leader {leader}, replica {replica}")

    # F-0 -------------------------------------------------------------------------------------
    eid = f"urn:ngsi-ld:DeviceProbe:{member}"
    long_v, tiny_v = 0.123456789012, 1.234e-9
    mnds.upsert([{"id": eid, "type": "DeviceProbe", "nonce": prop(long_v), "bid": prop(tiny_v)}])
    time.sleep(1)
    src = mnds.get_entity(eid, local=True)
    cpy = ldm.get_entity(eid, local=True)
    fed = lap.get_entity(eid)
    seen = {name: (val(e, "nonce"), val(e, "bid")) for name, e in
            ((f"{member}-nds", src), (f"copy on {leader}-ddm", cpy), ("laptop (federated)", fed))}
    report("F-0", "Floats are rendered with at most 9 decimals and tiny values as 0; copies inherit the rounding",
           any(v != (long_v, tiny_v) for v in seen.values()),
           f"wrote {long_v} and {tiny_v} on {member}-nds (MongoDB keeps them exactly); read back: "
           + "; ".join(f"{k} = {v[0]}, {v[1]}" for k, v in seen.items()),
           "every reader, and every copy made through /ex/v1/notify, gets the rendered value: precision is lost "
           "permanently in the DDM copies and values under ~5e-9 become 0 (this is the slides' 'six decimals')")
    mnds.delete_entity(eid)
    for h in [x for x in (leader, replica) if x]:
        ngsild.Broker(h, cfg.device(h).ddm, ctx).delete_entity(eid)

    # F-A -------------------------------------------------------------------------------------
    r = ldm.request("GET", ngsild.ENTITIES, params={"type": "DeviceKPI", "options": "keyValues"})
    ents = r.json()
    normalized = [e["id"] for e in ents if isinstance(e.get("cpu"), dict) and "type" in e["cpu"]]
    report("F-A", "options=keyValues ignored for entities merged from a local copy and a remote source",
           bool(normalized),
           f"GET {leader}-ddm /entities?type=DeviceKPI&options=keyValues -> {len(normalized)}/{len(ents)} entities "
           f"came back normalized",
           "clients must not rely on keyValues for federated reads; ask normalized and simplify client side")

    # F-J -------------------------------------------------------------------------------------
    one = lap.query(["Device", "DeviceKPI"])
    each = lap.query_each(["Device", "DeviceKPI"])
    report("F-J", "A multi-type federated query returns only one type per registration",
           len(one) < len(each),
           f"laptop GET /entities?type=Device,DeviceKPI -> {len(one)} entities {sorted({e['type'] for e in one})}; "
           f"one request per type -> {len(each)}",
           "issue federated queries one entity type at a time (ngsild.Broker.query_each)")

    # F-B -------------------------------------------------------------------------------------
    rid = f"urn:ngsi-ld:ContextSourceRegistration:finding:{uuid.uuid4().hex[:6]}"
    lap.create_registration({"id": rid, "type": "ContextSourceRegistration",
                             "information": [{"entities": [{"type": "FindingProbe"}]}],
                             "endpoint": BLACKHOLE, "mode": "inclusive", "operations": ["retrieveOps"],
                             "hostAlias": "blackhole", "management": {"localOnly": True, "timeout": 500, "cooldown": 30000}})
    try:
        res, t1 = ngsild.timed(lap.request, "GET", ngsild.ENTITIES, params={"type": "FindingProbe"})
        res2, t2 = ngsild.timed(lap.request, "GET", ngsild.ENTITIES, params={"type": "FindingProbe"})
    finally:
        lap.delete_registration(rid)
    status = getattr(res, "status_code", res)
    report("F-B", "Registration management.timeout and management.cooldown are not applied when forwarding",
           t1 > 0.9 and t2 > 0.9,
           f"source never answers; registration timeout=500 ms, cooldown=30 s; two queries took {t1:.2f} s and "
           f"{t2:.2f} s (HTTP {status}, no hint in the response that a source failed)",
           "every federated read waits the full forwarding timeout for each hung peer (5 s, hard-coded in 1.12.0) "
           "until the peer's registrations are deleted; results are silently partial")

    # F-C -------------------------------------------------------------------------------------
    rid = f"urn:ngsi-ld:ContextSourceRegistration:finding:{uuid.uuid4().hex[:6]}"
    code = lap.request("POST", ngsild.REGISTRATIONS, body={
        "id": rid, "type": "ContextSourceRegistration", "information": [{"entities": [{"type": "FindingProbe"}]}],
        "endpoint": BLACKHOLE, "mode": "inclusive", "operations": ["retrieveOps"], "hostAlias": "blackhole",
        "expiresAt": iso_in(2), "management": {"localOnly": True}}).status_code
    try:
        time.sleep(3)
        _, t = ngsild.timed(lap.request, "GET", ngsild.ENTITIES, params={"type": "FindingProbe"})
    finally:
        lap.delete_registration(rid)
    report("F-C", "Expired registrations (expiresAt in the past) are still used for forwarding",
           code == 201 and t > 0.9,
           f"registration created ({code}) with expiresAt = now + 2 s; queried 3 s later: {t:.2f} s (forwarded to the blackhole)",
           "expiresAt cannot be used to retire peers; the owner must delete registrations explicitly")

    # F-D -------------------------------------------------------------------------------------
    eid = f"urn:ngsi-ld:DeviceProbe:{member}"
    mnds.upsert([{"id": eid, "type": "DeviceProbe", "nonce": prop(1)}])
    time.sleep(1)
    before = ldm.get_entity(eid, local=True) is not None
    mnds.delete_entity(eid)
    time.sleep(2)
    after = ldm.get_entity(eid, local=True) is not None
    for h in [x for x in (leader, replica) if x]:
        ngsild.Broker(h, cfg.device(h).ddm, ctx).delete_entity(eid)
    trig = lap.request("POST", ngsild.SUBSCRIPTIONS, body={
        "id": f"urn:ngsi-ld:Subscription:finding:{uuid.uuid4().hex[:6]}", "type": "Subscription",
        "entities": [{"type": "FindingProbe"}], "notificationTrigger": ["entityCreated", "entityUpdated", "entityDeleted"],
        "notification": {"endpoint": {"uri": f"{SINK}/trigger"}}})
    if trig.status_code == 201:
        lap.delete_subscription(trig.headers.get("Location", "").rsplit("/", 1)[-1])
    report("F-D", "Deletions do not travel through copy subscriptions; notificationTrigger is not implemented",
           before and after,
           f"deleted {eid} on {member}-nds; copy on {leader}-ddm still present after 2 s: {after}; "
           f"subscription with notificationTrigger -> HTTP {trig.status_code}",
           "replicated records must be retired by status (e.g. status=left), not deleted; or the owner deletes every copy")

    # F-H -------------------------------------------------------------------------------------
    path = f"fh-{uuid.uuid4().hex[:6]}"
    sid = f"urn:ngsi-ld:Subscription:finding:{path}"
    eid = f"urn:ngsi-ld:FindingProbe:{path}"
    fb.create_subscription({"id": sid, "type": "Subscription", "entities": [{"type": "FindingProbe"}],
                            "notification": {"endpoint": {"uri": f"{SINK}/{path}"}}})
    try:
        fb.upsert([{"id": eid, "type": "FindingProbe", "status": prop("a"), "nonce": prop(1)}])
        time.sleep(0.5)
        n0 = sink_count(path)
        fb.request("PATCH", f"{ngsild.ENTITIES}/{eid}/attrs", body={"status": prop("b")})
        time.sleep(0.5)
        n_string = sink_count(path)
        fb.request("PATCH", f"{ngsild.ENTITIES}/{eid}/attrs", body={"nonce": prop(2)})
        time.sleep(0.5)
        n_number = sink_count(path)
    finally:
        fb.delete_subscription(sid)
        fb.delete_entity(eid)
    report("F-H", "-noNotifyFalseUpdate also suppresses REAL changes of String / Object / Array values",
           n_string == n0 and n_number > n_string,
           f"broker with -noNotifyFalseUpdate: notifications after create={n0}, after status 'a'->'b'={n_string}, "
           f"after nonce 1->2={n_number}",
           "do not use -noNotifyFalseUpdate on brokers that carry copies: status changes would never be copied")

    # F-I -------------------------------------------------------------------------------------
    path = f"fi-{uuid.uuid4().hex[:6]}"
    sid = f"urn:ngsi-ld:Subscription:finding:{path}"
    lap.request("POST", ngsild.SUBSCRIPTIONS, body={
        "id": sid, "type": "Subscription", "entities": [{"type": "FindingProbe"}], "q": 'issuedBy=="x"',
        "notification": {"endpoint": {"uri": f"{SINK}/{path}"}}})
    try:
        raw = lap.request("GET", f"{ngsild.SUBSCRIPTIONS}/{sid}").text
        try:
            json.loads(raw)
            valid = True
        except ValueError:
            valid = False
        lap.upsert([{"id": f"urn:ngsi-ld:FindingProbe:{path}", "type": "FindingProbe", "issuedBy": prop("x")}])
        time.sleep(0.7)
        hits = sink_count(path)
    finally:
        lap.delete_subscription(sid)
        lap.delete_entity(f"urn:ngsi-ld:FindingProbe:{path}")
    report("F-I", "Subscription q with a quoted string (\"...\") never matches and breaks GET /subscriptions",
           (not valid) or hits == 0,
           f"q=issuedBy==\"x\" accepted; GET /subscriptions/{{id}} valid JSON: {valid}; matching entity -> {hits} notifications",
           "write string literals in subscription q as %22...%22 (e.g. issuedBy==%22dev1%22), as Orion-LD's own tests do")

    # F-K -------------------------------------------------------------------------------------
    sid = f"urn:ngsi-ld:Subscription:finding:{uuid.uuid4().hex[:6]}"
    eid = f"urn:ngsi-ld:FindingProbe:{uuid.uuid4().hex[:6]}"
    fb.create_subscription({"id": sid, "type": "Subscription", "entities": [{"type": "FindingProbe"}],
                            "notification": {"endpoint": {"uri": f"{BLACKHOLE}/ngsi-ld/ex/v1/notify"}}})
    keep = requests.Session()
    hdr = {"Link": f'<{ctx}>; rel="http://www.w3.org/ns/json-ld#context"; type="application/ld+json"',
           "Content-Type": "application/json"}
    lat = []
    try:
        for i in range(3):
            t0 = time.monotonic()
            keep.post(f"{FINDINGS_BROKER}{ngsild.UPSERT}?options=update", headers=hdr, timeout=20,
                      data=json.dumps([{"id": eid, "type": "FindingProbe", "nonce": prop(i)}]))
            lat.append(time.monotonic() - t0)
        t0 = time.monotonic()
        fb.upsert([{"id": eid, "type": "FindingProbe", "nonce": prop(99)}])  # Connection: close
        closed = time.monotonic() - t0
    finally:  # two-phase clean-up: deleting it now, with notifications still waiting, would crash the broker (F-N)
        fb.patch_subscription(sid, {"isActive": False})
        time.sleep(7)
        fb.delete_subscription(sid)
        fb.delete_entity(eid)
    report("F-K", "A hung notification receiver stalls the connection that triggered the notification (~5 s)",
           max(lat[1:]) > 3,
           f"keep-alive writes to a broker whose subscription points at a peer that never answers: "
           f"{', '.join(f'{x:.2f} s' for x in lat)}; same write with 'Connection: close': {closed:.2f} s",
           "a frozen member stalls every keep-alive writer on the Leader's DDM (its swarm copies) until it is "
           "evicted; clients should close write connections, Orion-LD should notify asynchronously")

    # F-N -------------------------------------------------------------------------------------
    print("\n[F-N] running: crashes findings-broker on purpose (Docker restarts it), ~30 s ...", flush=True)
    crash_delete = crash_trial(fb, two_phase=False)
    crash_retire = crash_trial(fb, two_phase=True)
    report("F-N", "Deleting a subscription while its notifications wait on a hung receiver crashes the broker",
           crash_delete and not crash_retire,
           f"DELETE with 5 notifications pending on a peer that never answers: broker {'crashed' if crash_delete else 'survived'}; "
           f"same with PATCH isActive=false, wait 7 s, then DELETE: broker {'crashed' if crash_retire else 'survived'}",
           "evicting a frozen device deletes exactly such objects: the reconciler retires them in two phases. "
           "The same use-after-free exists for registrations deleted mid-forward (seen once on the laptop broker; "
           "upstream #1851, fixed on develop, not in 1.12.0)")

    print("\nSummary")
    for fid, title, rep in results:
        print(f"  {fid:4} {'REPRODUCED    ' if rep else 'not reproduced'}  {title}")
    print("\nNot automated here (README, F-L and F-M): on MongoDB 6.0, 1.12.0 fails at start-up and never listens; "
          "'Orion-LD 1.15.0' does not exist (latest release 1.12.0).")
    return 0
