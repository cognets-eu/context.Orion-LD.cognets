"""swarmctl - operate and inspect the CogNets broker federation demo.

Run through the wrapper in the demo folder:  ./swarmctl <command> [options]
"""

import argparse
import json
import os
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import requests

from . import config as C
from . import federation, ngsild
from .ngsild import age_s, now_iso, simplify, val

cfg = C.Config()
http = requests.Session()
DEVICES = [d.id for d in cfg.devices]


# ---------------------------------------------------------------------------------------- plumbing

def broker(name, timeout=(0.7, 6.0)):
    return ngsild.Broker(name, cfg.broker_url(name), cfg.context_url, timeout=timeout)


def agent_get(dev, path="/state", timeout=(0.4, 0.8)):
    try:
        return http.get(cfg.device(dev).agent + path, timeout=timeout).json()
    except (requests.RequestException, ValueError):
        return None


def csr_status(dev, timeout=(0.4, 0.8)):
    """Status of the Context Source Registry of a device (GET /csr/v1/status), None if it does not answer."""
    try:
        return http.get(cfg.device(dev).csr + "/csr/v1/status", timeout=timeout).json()
    except (requests.RequestException, ValueError, KeyError):
        return None


def agent_post(dev, path, body, timeout=(0.5, 10)):
    try:
        r = http.post(cfg.device(dev).agent + path, json=body, timeout=timeout)
        return r.status_code, (r.json() if r.content else None)
    except (requests.RequestException, ValueError) as e:
        return None, {"error": str(e)}


def parallel(fn, items):
    items = list(items)
    with ThreadPoolExecutor(max_workers=max(1, len(items))) as pool:
        return dict(zip(items, pool.map(fn, items)))


def states():
    """/state of every listed device, plus the members added at run time (not in the address book)."""
    sts = parallel(agent_get, DEVICES)
    for _ in range(2):
        extra = [m for m in swarm(sts)[3] if m not in sts and cfg.has(m)]
        if not extra:
            break
        sts.update(parallel(agent_get, extra))
    return sts


def device_ids(sts):
    return cfg.device_ids(extra=list(sts) + swarm(sts)[3])


def swarm(sts):
    """(era, leader, replica, members, leader_state) as seen by the acting leader, else the highest era."""
    acting = [s for s in sts.values() if s and s.get("role") == "leader"]
    if acting:
        s = max(acting, key=lambda x: x["era"])
    else:
        known = [s for s in sts.values() if s and s.get("era", 0) > 0]
        if not known:
            return 0, None, None, [], None
        s = max(known, key=lambda x: x["era"])
    return s["era"], s["leader"], s.get("replica"), s.get("members") or [], (s if s.get("role") == "leader" else None)


def leader_or_die(sts=None):
    era, leader, _, _, ls = swarm(sts or states())
    if not ls:
        sys.exit("No acting leader. Found the swarm first:  ./swarmctl found --leader dev1 --replica dev2")
    return leader


def ms(seconds):
    return f"{seconds * 1000:.0f} ms"


def uptime(seconds):
    if seconds is None:
        return "down"
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def short_type_counts(ents):
    out = {}
    for e in ents:
        out[e["type"]] = out.get(e["type"], 0) + 1
    return ", ".join(f"{n} {t}" for t, n in sorted(out.items())) or "nothing"


# ---------------------------------------------------------------------------------------- status

def laptop_view():
    res, dt = ngsild.timed(broker("laptop-broker").query_each, ["SwarmMembership", "Device", "DeviceKPI"])
    return res, dt


def render_status(sts, objs, lap):
    era, leader, replica, members, ls = swarm(sts)
    lines = []
    image = os.environ.get("ORION_LD_IMAGE", "?")
    if era == 0:
        lines.append(f"Swarm  not founded yet   (Orion-LD image {image})")
    else:
        rnd = ls.get("round") if ls else "?"
        lines.append(f"Swarm  era {era} · leader {leader}{'' if ls else ' (not acting)'} · replica {replica or '-'} · "
                     f"members {', '.join(members)} · round {rnd}   (Orion-LD image {image})")
    lines.append("")
    ups = parallel(lambda n: broker(n).uptime_s(), cfg.all_broker_names(extra=members))
    alive = {n: u is not None for n, u in ups.items()}
    lines.append(f"{'DEVICE':7} {'ROLE':12} {'AGENT':6} {'NDS':7} {'DDM':7} {'LIFE-SIGN AT LEADER':21} {'SHARE':6} "
                 f"{'GAMERESULT LATENCY'}")
    for d in device_ids(sts):
        s = sts.get(d)
        nds, ddm = uptime(ups[f"{d}-nds"]), uptime(ups[f"{d}-ddm"])
        if not s and not alive[f"{d}-nds"] and not alive[f"{d}-ddm"]:
            m = ((ls or {}).get("membership") or {}).get(d)
            note = f"{m.get('kpiAgeS')}s {m['status']}" if m else "not started / unreachable"
            lines.append(f"{d:7} {'-':12} {'down':6} {nds:7} {ddm:7} {note}")
            continue
        m = ((ls or {}).get("membership") or {}).get(d) if d != leader else None
        life = "-" if not m else f"{m.get('kpiAgeS') if m.get('kpiAgeS') is not None else '?'}s {m.get('status')}"
        role = s["role"] if s else "?"
        share = "" if not s or s.get("lastShare") is None else f"{s['lastShare']:.2f}"
        lat = "" if not s or s.get("lastResultLatencyMs") is None else f"{s['lastResultLatencyMs']} ms"
        lines.append(f"{d:7} {role:12} {'up' if s else 'down':6} {nds:7} {ddm:7} {life:21} {share:6} {lat}")
    lines.append(f"  (NDS/DDM columns: broker uptime; laptop-broker {uptime(ups['laptop-broker'])}. "
                 f"A broker younger than the swarm was restarted - see finding F-N.)")
    lines.append("")
    lines.append("FEDERATION  registrations / copy subscriptions in service on each broker (+ being retired)")
    row, total_r, total_s, retiring = [], 0, 0, 0
    for n in cfg.all_broker_names(extra=members):
        regs, subs = objs.get(n, (None, None))
        if regs is None:
            cell = "-" if not alive.get(n) else "?"
        else:
            ar, as_ = federation.active(regs), federation.active(subs)
            r = len(regs) + len(subs) - len(ar) - len(as_)
            total_r, total_s, retiring = total_r + len(ar), total_s + len(as_), retiring + r
            cell = f"{len(ar)} / {len(as_)}" + (f" +{r}" if r else "")
        row.append(f"{n:14} {cell:9}")
        if len(row) == 3:
            lines.append("  " + "   ".join(row))
            row = []
    if row:
        lines.append("  " + "   ".join(row))
    if members and leader:
        regs, subs = federation.desired_plan(cfg, members, leader, replica).counts()
        n = len(members)
        lines.append(f"  total {total_r} registrations, {total_s} copy subscriptions"
                     + (f", {retiring} being retired" if retiring else "")
                     + f"   (plan for n={n}: n + n(n-1) + n = {regs} registrations, (n-1) + 2n = {subs} subscriptions)")
    if ls and ls.get("csr"):
        c = ls["csr"]
        lines.append(f"  CSR of the Leader ({ls['device']}-csr): " + (
            "does not answer its agent - nobody maintains the federation" if not c.get("reachable")
            else f"active, lease {c.get('leaseRemainingS')} s, " + ("current state applied" if c.get("applied") else "applying the current state")
            if c.get("active") else "passive - nobody maintains the federation"))
    if ls and ls.get("lastReconcile"):
        r = ls["lastReconcile"]
        lines.append(f"  last pass {r['at'][11:19]} ({r['seconds']} s): created {r['created']}, "
                     f"revived {r.get('revived', 0)}, retired {r.get('retired', 0)}, deleted {r['deleted']}, "
                     f"backfilled {sum(r['backfilled'].values())}, unreachable {r['unreachable'] or 'none'}")
    lines.append("")
    res, dt = lap
    if isinstance(res, Exception):
        lines.append(f"LAPTOP VIEW  federated query via laptop-broker failed after {ms(dt)}: {res}")
    else:
        lines.append(f"LAPTOP VIEW  federated GET /entities on laptop-broker (one request per type): "
                     f"{short_type_counts(res)} in {ms(dt)}")
    ev = (ls or {}).get("events") or next((s.get("events") for s in sts.values() if s), [])
    if ev:
        lines.append("")
        lines.append(f"RECENT EVENTS ({ls['device'] if ls else 'a device'})")
        lines += [f"  {e}" for e in ev[-8:]]
    return lines


def cmd_status(args):
    sts = states()
    objs = federation.managed_objects(cfg, extra=swarm(sts)[3])
    print("\n".join(render_status(sts, objs, laptop_view())))


def cmd_watch(args):
    lap = [(Exception("pending"), 0.0)]

    def refresher():
        while True:
            lap[0] = laptop_view()
            time.sleep(args.interval)
    threading.Thread(target=refresher, daemon=True).start()
    try:
        while True:
            sts = states()
            out = render_status(sts, federation.managed_objects(cfg, timeout=(0.4, 0.8), extra=swarm(sts)[3]), lap[0])
            sys.stdout.write("\033[H\033[2J" + time.strftime("%H:%M:%S  ") + "swarmctl watch (Ctrl-C to stop)\n\n"
                             + "\n".join(out) + "\n")
            sys.stdout.flush()
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass


# ---------------------------------------------------------------------------------------- roles

def wait_for(pred, timeout, step=0.5):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return None


def wait_reconciled(timeout=20):
    def done():
        sts = states()
        _, _, _, _, ls = swarm(sts)
        r = ls and ls.get("lastReconcile")
        quiet = r and not any(r.get(k) for k in ("created", "revived", "retired", "deleted")) and not r["errors"]
        return r if quiet else None
    agent_post(leader_or_die(), "/reconcile", {})
    return wait_for(done, timeout, 1.0)


def cmd_found(args):
    code, body = agent_post(args.leader, "/lock/found", {"replica": args.replica})
    if code != 200:
        sys.exit(f"found failed ({code}): {body}")
    print(f"Founded: era {body['era']}, leader {body['leader']}, replica {body['replica']}, members {body['members']}")
    print("Waiting for the federation to settle ...")
    r = wait_reconciled()
    print(f"Federation in place: {r['registrations']} registrations, {r['copySubscriptions']} copy subscriptions." if r
          else "Federation not settled yet - check ./swarmctl status")


def cmd_elect(args):
    sts = states()
    leader = leader_or_die(sts)
    if leader == args.leader:
        sys.exit(f"{leader} already leads")
    if args.leader not in swarm(sts)[3]:
        sys.exit(f"{args.leader} is not a member of the swarm (members: {swarm(sts)[3]})")
    t0 = time.monotonic()
    code, body = agent_post(leader, "/lock/handover", {"leader": args.leader})
    if code != 200:
        sys.exit(f"hand-over refused ({code}): {body}")
    if not (body.get("handover") or {}).get("ok"):
        sys.exit(f"hand-over failed: {args.leader} did not take the lock (unreachable or no majority): {body}")
    ok = wait_for(lambda: (agent_get(args.leader) or {}).get("role") == "leader", 15)
    if not ok:
        sys.exit("the new leader did not take the lock in 15 s")
    s = agent_get(args.leader)
    print(f"Hand-over {leader} -> {args.leader} in {time.monotonic() - t0:.2f} s: era {s['era']}, replica {s['replica']}")
    r = wait_reconciled()
    print("Federation re-pointed." if r else "Federation not settled yet - check ./swarmctl status")


def cmd_resign(args):
    """Force an election: the Leader gives up the lock without naming a successor."""
    sts = states()
    era, leader, replica, members, ls = swarm(sts)
    if not ls:
        sys.exit("No acting leader.")
    t0 = time.monotonic()
    code, body = agent_post(leader, "/lock/resign", {})
    if code != 200:
        sys.exit(f"resign refused ({code}): {body}")
    print(f"{leader} resigned the lock of era {era}. The members hold an election "
          f"(mock rule: the Replica, {replica or 'none'}, stands first; then the others one at a time).")

    def elected():
        e, l, r, m, s = swarm(states())
        return (e, l, r) if s and e > era else None
    won = wait_for(elected, 30)
    if not won:
        sys.exit("no leader elected within 30 s")
    print(f"Elected {won[1]} for era {won[0]} in {time.monotonic() - t0:.2f} s; replica {won[2]}")
    r = wait_reconciled()
    print("Federation re-pointed." if r else "Federation not settled yet - check ./swarmctl status")


def cmd_leave(args):
    """A device leaves the swarm on purpose (a Leader hands the lock over first). Its containers keep running."""
    code, body = agent_post(args.device, "/leave", {})
    if code != 200:
        sys.exit(f"leave failed ({code}): {body}")
    print(f"{args.device} left the swarm: era {body.get('era')}, leader {body.get('leader')}, members {body.get('members')}")
    r = wait_reconciled()
    print("Federation updated." if r else "Federation not settled yet - check ./swarmctl status")


# ---------------------------------------------------------------------------------------- services

def cmd_deploy(args):
    leader = leader_or_die()
    t0 = time.monotonic()
    code, body = agent_post(leader, "/model/execute", {"service": args.service, "submodels": args.submodels})
    if code != 200:
        sys.exit(f"deploy failed ({code}): {body}")
    print(f"M1  console -> DSM of leader {leader}: POST /model/execute {args.service}")
    print(f"M4  plan written to {leader}-ddm; M5 copies it to every DDM; M6 each DDM notifies its own NWO")
    for sid, dev in body["assignments"].items():
        print(f"      {sid:40} -> {dev}")
    print("M10 results go to each device's own NDS; M12/M13 copy them to the Leader and Replica DDMs")
    lap = broker("laptop-broker")

    def all_done():
        try:
            ws = lap.query(["WorkloadStatus"], q=f'service=="{args.service}"')
        except ngsild.BrokerError:
            return None
        done = [w for w in ws if val(w, "status") == "done"]
        return done if len(done) >= args.submodels else None
    done = wait_for(all_done, 30)
    if not done:
        sys.exit("not all submodels reported done within 30 s - see ./swarmctl service " + args.service)
    print(f"\nAll {args.submodels} results visible on the laptop broker (federated read) {time.monotonic() - t0:.1f} s after the request:")
    for w in sorted(done, key=lambda x: x["id"]):
        print(f"      {w['id']:40} {val(w, 'result')}")


def cmd_service(args):
    lap = broker("laptop-broker")
    res, dt = ngsild.timed(lap.query_each, ["Model", "Submodel", "WorkloadStatus"], q=f'service=="{args.service}"')
    if isinstance(res, Exception):
        sys.exit(str(res))
    print(f"{args.service}: {short_type_counts(res)} (federated read via laptop-broker in {ms(dt)})")
    for e in sorted(res, key=lambda x: (x["type"], x["id"])):
        s = simplify(e)
        if e["type"] == "Submodel":
            print(f"  Submodel        {e['id']:40} bestNodeId={s.get('bestNodeId')}")
        elif e["type"] == "WorkloadStatus":
            print(f"  WorkloadStatus  {e['id']:40} {s.get('status')}  {s.get('result')}")
        else:
            print(f"  Model           {e['id']:40} status={s.get('status')} era={s.get('era')}")


# ---------------------------------------------------------------------------------------- federation

def cmd_federation(args):
    members = swarm(states())[3]
    objs = federation.managed_objects(cfg, extra=members)
    for n in cfg.all_broker_names(extra=members):
        regs, subs = objs[n]
        if regs is None:
            print(f"{n}: unreachable")
            continue
        if not regs and not subs and not args.all:
            continue
        ar, as_ = federation.active(regs), federation.active(subs)
        retiring = len(regs) + len(subs) - len(ar) - len(as_)
        print(f"{n}:  {len(ar)} registrations, {len(as_)} copy subscriptions"
              + (f"  (+{retiring} being retired)" if retiring else ""))
        for g in sorted(regs, key=lambda x: x["id"]):
            types = [e["type"] for i in g.get("information", []) for e in i.get("entities", [])]
            mark = "  [retiring]" if federation.is_retired(g) else ""
            print(f"   CSR  -> {g['endpoint']:24} {g.get('mode')}/{','.join(g.get('operations', []))} "
                  f"types={','.join(types)}{mark}" if args.details else f"   CSR  -> {g['endpoint']}{mark}")
        for s in sorted(subs, key=lambda x: x["id"]):
            nt = s.get("notification", {})
            extra = (f" status={nt.get('status')} sent={nt.get('timesSent', 0)} failed={nt.get('timesFailed', 0)}"
                     f" lastFailure={nt.get('lastFailure', '-')}") if args.details else ""
            q = f" q={s['q']}" if args.details and s.get("q") else ""
            mark = "  [retiring]" if federation.is_retired(s) else ""
            print(f"   COPY -> {nt.get('endpoint', {}).get('uri')}{q}{extra}{mark}")


def cmd_query(args):
    b = broker(args.broker, timeout=(0.7, 15))
    types = args.type.split(",")
    for i in range(args.repeat):
        if args.id:
            res, dt = ngsild.timed(b.get_entity, args.id, local=args.local)
            res = [] if res is None else ([res] if isinstance(res, dict) else res)
        elif args.multi:
            res, dt = ngsild.timed(b.query, types, local=args.local)  # one request: shows finding F-J
        else:
            res, dt = ngsild.timed(b.query_each, types, local=args.local)
        stamp = time.strftime("%H:%M:%S")
        if isinstance(res, Exception):
            print(f"{stamp}  {args.broker}: failed after {ms(dt)}: {res}")
        else:
            ids = sorted({e["id"].rsplit(":", 1)[-1] for e in res})
            print(f"{stamp}  {args.broker} {'local' if args.local else 'federated'} {args.id or args.type}: "
                  f"{len(res)} entities in {ms(dt):>8}   [{', '.join(ids)}]")
            if args.show:
                print(json.dumps([simplify(e) for e in res], indent=2))
        if i < args.repeat - 1:
            time.sleep(args.interval)


def cmd_probe(args):
    sts = states()
    era, leader, replica, members, ls = swarm(sts)
    if not ls:
        sys.exit("No acting leader.")
    print("Copy latency, measured end to end (write on the source broker -> visible with local=true on the target)\n")

    def wait_copy(target, eid, nonce, t0, limit=10.0):
        b = broker(target, timeout=(0.5, 1.0))
        while time.monotonic() - t0 < limit:
            try:
                if val(b.get_entity(eid, local=True), "nonce") == nonce:
                    return time.monotonic() - t0
            except ngsild.BrokerError:
                pass
            time.sleep(0.005)
        return None

    holders = [h for h in (leader, replica) if h]
    print(f"Device records  (NDS of each member -> DDMs of Leader {leader} and Replica {replica}):")
    for d in members:
        nonce, eid = uuid.uuid4().hex[:8], f"urn:ngsi-ld:DeviceProbe:{d}"
        t0 = time.monotonic()
        try:
            broker(f"{d}-nds").upsert([{"id": eid, "type": "DeviceProbe", "nonce": ngsild.prop(nonce),
                                         "writtenAt": ngsild.prop(now_iso())}])
        except ngsild.BrokerError as e:
            print(f"  {d}-nds: {e}")
            continue
        res = parallel(lambda h: wait_copy(f"{h}-ddm", eid, nonce, t0), holders)
        print("  " + f"{d}-nds -> " + ", ".join(f"{h}-ddm {ms(v) if v else 'NOT ARRIVED'}" for h, v in res.items()))
    print(f"\nSwarm records   ({leader}-ddm -> DDM of every member):")
    nonce, eid = uuid.uuid4().hex[:8], "urn:ngsi-ld:SwarmProbe:probe"
    t0 = time.monotonic()
    broker(f"{leader}-ddm").upsert([{"id": eid, "type": "SwarmProbe", "nonce": ngsild.prop(nonce),
                                     "issuedBy": ngsild.prop(leader), "writtenAt": ngsild.prop(now_iso())}])
    res = parallel(lambda d: wait_copy(f"{d}-ddm", eid, nonce, t0), [m for m in members if m != leader])
    print("  " + ", ".join(f"{d}-ddm {ms(v) if v else 'NOT ARRIVED'}" for d, v in res.items()))
    print("\nFederated reads (read-only registrations, answered from local data + forwarded requests):")
    for name in ["laptop-broker"] + [f"{m}-ddm" for m in members]:
        res, dt = ngsild.timed(broker(name, timeout=(0.7, 15)).query, ["DeviceKPI"])
        n = "error" if isinstance(res, Exception) else f"{len({e['id'] for e in res})} DeviceKPI"
        print(f"  {name:14} GET /entities?type=DeviceKPI -> {n} in {ms(dt)}")


# ---------------------------------------------------------------------------------------- verify

def cmd_verify(args):
    sys.exit(0 if verify() else 1)


def verify(out=print):
    """The checks of the broker layer (README, "What verify checks"). Returns True if all pass."""
    results = []

    def check(name, ok, detail=""):
        results.append(ok)
        out(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  - {detail}" if detail else ""))

    sts = states()
    era, leader, replica, members, ls = swarm(sts)
    out(f"Verifying the broker layer for era {era}, leader {leader}, replica {replica}, members {members}\n")
    check("an acting leader holds the lock", bool(ls))
    if not ls:
        return False
    views = {d: (s["era"], s["leader"]) for d, s in sts.items() if s and d in members}
    check("every member agrees on era and leader", len(set(views.values())) == 1, str(views))

    plan = federation.desired_plan(cfg, members, leader, replica)
    objs = federation.managed_objects(cfg, extra=members)
    reg_ok = sub_ok = True
    for n in cfg.all_broker_names(extra=members):
        regs, subs = objs[n]
        want_r, want_s = set(plan.registrations.get(n, {})), set(plan.subscriptions.get(n, {}))
        if regs is None:
            if want_r or want_s:
                reg_ok = False
                out(f"        {n} unreachable but should hold {len(want_r)} registrations / {len(want_s)} subscriptions")
            continue
        if {g["id"] for g in federation.active(regs)} != want_r:
            reg_ok = False
            out(f"        {n}: registrations in service differ from plan")
        if {s["id"] for s in federation.active(subs)} != want_s:
            sub_ok = False
            out(f"        {n}: copy subscriptions in service differ from plan")
    nr, ns = plan.counts()
    retiring = sum(len(r or []) + len(s or []) - len(federation.active(r)) - len(federation.active(s))
                   for r, s in objs.values())
    check(f"CSR registrations in service match the plan ({nr} = n + n(n-1) + n for n={len(members)})", reg_ok)
    check(f"copy subscriptions in service match the plan ({ns})", sub_ok,
          f"{retiring} more being retired (deleted {federation.RETIRE_GRACE_S}+ s after being neutralised)" if retiring else "")
    failing = [(n, s["id"]) for n, (_, subs) in objs.items() if subs for s in federation.active(subs)
               if s.get("notification", {}).get("status") == "failed"]
    check("no copy subscription is in status 'failed'", not failing, str(failing) if failing else "")

    sc_ok, gr_detail = True, []
    leader_round = int(val(broker(f"{leader}-ddm").get_entity(C.GAME_RESULT_ID, local=True), "round", 0) or 0)
    for m in members:
        b = broker(f"{m}-ddm")
        sc = b.get_entity(C.SWARM_CONTEXT_ID, local=True)
        gr = b.get_entity(C.GAME_RESULT_ID, local=True)
        if val(sc, "era") != era or val(sc, "leader") != leader:
            sc_ok = False
            gr_detail.append(f"{m}: SwarmContext era={val(sc, 'era')} leader={val(sc, 'leader')}")
        if leader_round - int(val(gr, "round", 0) or 0) > 1:
            sc_ok = False
            gr_detail.append(f"{m}: GameResult round {val(gr, 'round')} vs leader {leader_round}")
    check("swarm records: every member DDM holds the current SwarmContext and GameResult (copies, local=true)",
          sc_ok, "; ".join(gr_detail))

    dev_ok, dev_detail = True, []
    for h in [x for x in (leader, replica) if x]:
        kpis = {e["id"].rsplit(":", 1)[1]: (e.get("cpu") or {}).get("observedAt")
                for e in broker(f"{h}-ddm").query(["DeviceKPI"], local=True)}
        devs = {e["id"].rsplit(":", 1)[1] for e in broker(f"{h}-ddm").query(["Device"], local=True)}
        for m in members:
            if m not in devs or m not in kpis or (age_s(kpis[m]) or 99) > C.STALE_AFTER_S:
                dev_ok = False
                dev_detail.append(f"{h}-ddm lacks fresh records of {m}")
    check("device records: Leader and Replica DDMs hold Device + fresh DeviceKPI of every member", dev_ok,
          "; ".join(dev_detail))

    lap_res, dt = ngsild.timed(broker("laptop-broker").query, ["Device"])
    lap_ids = set() if isinstance(lap_res, Exception) else {e["id"].rsplit(":", 1)[1] for e in lap_res}
    check(f"laptop broker sees every member's Device through federation ({ms(dt)})", set(members) <= lap_ids,
          f"sees {sorted(lap_ids)}")
    fed_ok, fed_detail = True, []
    for m in members:
        res, dt = ngsild.timed(broker(f"{m}-ddm").query, ["DeviceKPI"])
        ids = set() if isinstance(res, Exception) else {e["id"].rsplit(":", 1)[1] for e in res}
        if not set(members) <= ids or dt > 1.0:
            fed_ok = False
        fed_detail.append(f"{m}-ddm {len(ids)} in {ms(dt)}")
    check("every member DDM reads the DeviceKPI of all members (local copies + mesh), each under 1 s", fed_ok,
          "; ".join(fed_detail))
    swarm_from_nds = all(val(broker(f"{m}-nds").get_entity(C.SWARM_CONTEXT_ID), "era") == era for m in members)
    check("every NDS reads the SwarmContext through its local registration (NDS -> own DDM)", swarm_from_nds)

    m = next((x for x in members if x not in (leader, replica)), None) or members[-1]
    code = broker(f"{m}-nds").request(
        "PATCH", f"{ngsild.ENTITIES}/{C.SWARM_CONTEXT_ID}", body={"era": ngsild.prop(-1)}).status_code
    own_copy = val(broker(f"{m}-ddm").get_entity(C.SWARM_CONTEXT_ID, local=True), "era")
    check("registrations are read-only: a PATCH sent to an NDS is not forwarded to the DDM it reads from",
          code == 404 and own_copy == era, f"PATCH SwarmContext on {m}-nds -> HTTP {code}; {m}-ddm still era {own_copy}")
    out(f"\n{sum(results)}/{len(results)} checks passed")
    return all(results)


# ---------------------------------------------------------------------------------------- main

def device_arg(value):
    if not cfg.has(value):
        raise argparse.ArgumentTypeError(f"not a device: {value} (dev1 ... dev99)")
    return value


def main():
    p = argparse.ArgumentParser(prog="swarmctl", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status", help="one-shot overview of roles, brokers and federation")
    w = sub.add_parser("watch", help="live overview, refreshed every --interval seconds")
    w.add_argument("--interval", type=float, default=1.0)
    f = sub.add_parser("found", help="found the swarm (mock first election)")
    f.add_argument("--leader", required=True, choices=DEVICES)
    f.add_argument("--replica", choices=DEVICES)
    e = sub.add_parser("elect", help="planned hand-over of the lock to another member")
    e.add_argument("--leader", required=True, type=device_arg)
    sub.add_parser("resign", help="force an election: the Leader gives up the lock without naming a successor")
    lv = sub.add_parser("leave", help="a device leaves the swarm on purpose (its containers keep running)")
    lv.add_argument("device", type=device_arg)
    d = sub.add_parser("deploy", help="ask the Leader's DSM to run a (mock) service: M1-M13")
    d.add_argument("service")
    d.add_argument("--submodels", type=int, default=3)
    s = sub.add_parser("service", help="show a service's plan and results (federated read via the laptop broker)")
    s.add_argument("service")
    fe = sub.add_parser("federation", help="list registrations and copy subscriptions per broker")
    fe.add_argument("--details", action="store_true")
    fe.add_argument("--all", action="store_true", help="also list brokers that hold nothing")
    q = sub.add_parser("query", help="timed NGSI-LD query on any broker")
    q.add_argument("type", help="entity type(s), comma separated")
    q.add_argument("--broker", default="laptop-broker", help="dev1-nds, dev2-ddm, laptop-broker, ...")
    q.add_argument("--id")
    q.add_argument("--local", action="store_true", help="local=true: only the broker's own data, no forwarding")
    q.add_argument("--repeat", type=int, default=1)
    q.add_argument("--interval", type=float, default=1.0)
    q.add_argument("--show", action="store_true", help="print the entities (simplified)")
    q.add_argument("--multi", action="store_true",
                   help="send all types in ONE request (default: one request per type, see finding F-J)")
    sub.add_parser("probe", help="measure copy latency and federated read latency")
    sub.add_parser("verify", help="automated checks of the broker layer (exit code 1 on failure)")
    sub.add_parser("findings", help="reproduce the Orion-LD issues found while building this demo")
    sub.add_parser("reconcile", help="ask the Leader to reconcile the federation now")
    args = p.parse_args()
    if args.cmd == "findings":
        from . import findings
        sys.exit(findings.run(cfg))
    if args.cmd == "reconcile":
        print(agent_post(leader_or_die(), "/reconcile", {}))
        return
    globals()[f"cmd_{args.cmd}"](args)


if __name__ == "__main__":
    main()
