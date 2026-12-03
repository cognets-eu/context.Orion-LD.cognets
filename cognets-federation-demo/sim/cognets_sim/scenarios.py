"""Scenarios that put the broker federation through failures and changes, and check that it holds.

    ./swarmctl scenario list
    ./swarmctl scenario run leader-failure
    (or "Run scenario" in the web console)

Each scenario acts on the running swarm, through Docker (cut off, switch off, add and remove devices) and
the agents' lock API (hand-over, resignation). It measures how long the swarm takes to elect a Leader and
how long the federation takes to match the plan again, checks that the records stay readable, and ends with
the checks of `swarmctl verify`. The last line is "RESULT PASS ..." or "RESULT FAIL ...", the exit code 0 or 1.
A scenario that is stopped halfway restores the devices it cut off or switched off.

It runs in the `ui` container, where the Docker socket is mounted. Demo tooling, not a CogNets block.
"""

import argparse
import json
import random
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from . import config as C
from . import federation, ngsild
from . import swarmctl as ctl

CATALOGUE = [
    {"name": "participant-failure", "title": "A member is cut off", "minutes": 1, "params": [],
     "about": "A member that is neither Leader nor Replica stops answering. Reads wait for it until the Leader "
              "evicts it, its paths are retired, its records stay readable from the copies. Then it comes back."},
    {"name": "replica-failure", "title": "The Replica is cut off", "minutes": 1, "params": [],
     "about": "The Leader evicts the Replica and picks a new one; device copies are re-pointed and backfilled. "
              "Then the old Replica comes back as a member."},
    {"name": "leader-failure", "title": "The Leader is cut off", "minutes": 1, "params": [],
     "about": "The Leader stops answering without warning. The Replica takes the lock after the lease runs out, "
              "every copy is re-pointed to it, the old Leader's records stay readable. Then the old Leader returns."},
    {"name": "leader-off", "title": "The Leader is switched off", "minutes": 1, "params": [],
     "about": "Same as above, but the Leader's containers stop (a clean loss) and start again."},
    {"name": "forced-election", "title": "Forced election", "minutes": 0.5, "params": [],
     "about": "The Leader gives up the lock without naming a successor. The members elect a new Leader "
              "(mock rule: the Replica stands first) and the federation follows."},
    {"name": "handover", "title": "Planned hand-over", "minutes": 0.5, "params": ["device"],
     "about": "The lock moves to a chosen member (a random one if none is given); the federation follows."},
    {"name": "double-failure", "title": "Leader and Replica lost together", "minutes": 1.5, "params": [],
     "about": "Needs 5 members (devices are added if needed), so that a majority survives. A third member takes "
              "the lock. The two lost devices' current records were copied only to the two lost DDMs: until they "
              "return, they are unreadable, or readable but stale from copies an earlier Leader kept."},
    {"name": "scale-out", "title": "Add devices", "minutes": 1, "params": ["count"],
     "about": "Several devices are created and join at once. Registrations grow as n + n(n-1) + n, "
              "copy subscriptions as (n-1) + 2n."},
    {"name": "scale-in", "title": "Remove devices", "minutes": 1, "params": ["count"],
     "about": "Members (never the Leader) leave the swarm one after another and their devices are deleted. "
              "Their paths are retired at once instead of after an eviction."},
    {"name": "leader-leaves", "title": "The Leader is decommissioned", "minutes": 0.5, "params": [],
     "about": "The Leader hands the lock over, leaves the swarm, and its device is deleted."},
    {"name": "rolling-restart", "title": "Rolling restart", "minutes": 3, "params": [],
     "about": "Every member is switched off and on again, one at a time, the Leader last."},
    {"name": "full", "title": "Everything, one after another", "minutes": 9, "params": [],
     "about": "Member, Replica and Leader failure, forced election, hand-over, 2 devices added, Leader and Replica "
              "lost together, 2 devices removed, with a summary at the end."},
]

cfg = ctl.cfg
_dc = None


def dc():
    global _dc
    if _dc is None:
        from .devices import DeviceControl
        _dc = DeviceControl(cfg)
        _dc.require()
    return _dc


class Abort(Exception):
    pass


class Run:
    def __init__(self, name):
        self.name, self.t0 = name, time.monotonic()
        self.checks, self.metrics, self.touched = [], {}, []

    def say(self, text=""):
        print(f"{time.monotonic() - self.t0:6.1f} s  {text}", flush=True)

    def check(self, what, ok, detail=""):
        self.checks.append((what, bool(ok)))
        print(f"          {'PASS' if ok else 'FAIL'}  {what}" + (f"  ({detail})" if detail else ""), flush=True)
        return ok

    def info(self, text):
        print(f"          NOTE  {text}", flush=True)

    def metric(self, key, seconds):
        self.metrics[key] = seconds

    def ok(self):
        return bool(self.checks) and all(ok for _, ok in self.checks)

    def summary(self):
        m = ", ".join(f"{k} {v:.1f} s" for k, v in self.metrics.items())
        passed = sum(ok for _, ok in self.checks)
        return f"{self.name}: {passed}/{len(self.checks)} checks" + (f"; {m}" if m else "")


# ------------------------------------------------------------------------------------------- observing

def view():
    sts = ctl.states()
    era, leader, replica, members, ls = ctl.swarm(sts)
    return {"era": era, "leader": leader, "replica": replica, "members": list(members), "acting": bool(ls), "sts": sts}


def wait(pred, timeout, step=0.5):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        v = pred()
        if v:
            return v, time.monotonic() - t0
        time.sleep(step)
    return None, time.monotonic() - t0


def settled():
    """The federation in service is exactly the plan for the current roles, delivering, and every member agrees."""
    v = view()
    if not v["acting"]:
        return None
    members = v["members"]
    plan = federation.desired_plan(cfg, members, v["leader"], v["replica"])
    objs = federation.managed_objects(cfg, timeout=(0.4, 1.0), extra=members)
    for n in cfg.all_broker_names(extra=members):
        regs, subs = objs[n]
        want_r, want_s = set(plan.registrations.get(n, {})), set(plan.subscriptions.get(n, {}))
        if regs is None:
            if want_r or want_s:
                return None
            continue
        if {g["id"] for g in federation.active(regs)} != want_r or {s["id"] for s in federation.active(subs)} != want_s:
            return None
        # ... and delivering: a revived copy keeps its old "failed" status until its next notification succeeds
        if any(s.get("notification", {}).get("status") == "failed" for s in federation.active(subs)):
            return None
    # ... and every member knows the same era, Leader and members. Members travel with the lock's renewals
    # (once a second): a swarm cut down before a new member is known to all cannot elect (stale majorities).
    views = {d: (s["era"], s["leader"], tuple(sorted(s.get("members") or []))) for d, s in v["sts"].items() if s and d in members}
    if len(views) != len(members) or len(set(views.values())) != 1:
        return None
    # ... and the Leader's CSR has finished a pass for exactly this state: the objects can match the plan
    # while the backfill of a new copy is still under way.
    st = ctl.csr_status(v["leader"])
    if not (st and st.get("applied") and st.get("era") == v["era"] and sorted(st.get("members") or []) == sorted(members)):
        return None
    v["plan"] = plan.counts()
    return v


def wait_settled(run, since, label, timeout=75):
    v, _ = wait(settled, timeout, 1.0)
    dt = time.monotonic() - since
    run.check(f"the federation matches the plan again after the {label}", v,
              f"{dt:.1f} s; {v['plan'][0]} registrations, {v['plan'][1]} copy subscriptions for {len(v['members'])} members"
              if v else f"not within {timeout} s")
    if v:
        run.metric(f"settled after {label}", dt)
    return v


def laptop_sees():
    try:
        return {e["id"].rsplit(":", 1)[1] for e in ctl.broker("laptop-broker", timeout=(0.7, 15)).query(["Device"])}
    except ngsild.BrokerError:
        return set()


def kpi_ages(devs):
    try:
        kpis = ctl.broker("laptop-broker", timeout=(0.7, 15)).query(["DeviceKPI"])
    except ngsild.BrokerError:
        return {}
    out = {}
    for e in kpis:
        d = e["id"].rsplit(":", 1)[1]
        obs = (e.get("cpu") or {}).get("observedAt")
        if d in devs and obs:
            out[d] = round(ngsild.age_s(obs))
    return out


def read_time():
    _, dt = ngsild.timed(ctl.broker("laptop-broker", timeout=(0.7, 15)).query, ["DeviceKPI"])
    return dt


def verify(run):
    run.say("swarmctl verify")
    def out(text):
        for line in str(text).split("\n"):
            print(f"          {line}".rstrip(), flush=True)
    ok = ctl.verify(out=out)
    run.check("swarmctl verify: every check passes", ok)


def need_leader(run):
    v = view()
    if not v["acting"]:
        raise Abort("no acting leader: found the swarm first (Found swarm in the console, or ./swarmctl found ...)")
    run.say(f"era {v['era']}: leader {v['leader']}, replica {v['replica'] or 'none'}, members {', '.join(v['members'])}")
    return v


def ensure_members(run, n):
    v = view()
    if len(v["members"]) < n:
        run.say(f"this scenario needs {n} members, the swarm has {len(v['members'])}")
        add_devices(run, n - len(v["members"]))
        wait_settled(run, time.monotonic(), "devices joined")
    return view()


# ------------------------------------------------------------------------------------------- acting

def act(run, how, dev):
    d = dc()
    if how == "cut":
        d.cut(dev)
        run.touched.append((dev, "cut"))
    elif how == "off":
        d.off(dev)
        run.touched.append((dev, "off"))
    elif how == "restore":
        d.restore(dev)
        run.touched = [t for t in run.touched if t[0] != dev]
    elif how == "on":
        d.on(dev)
        run.touched = [t for t in run.touched if t[0] != dev]


def add_devices(run, k):
    d = dc()
    new, exclude = [], set()
    for _ in range(k):
        dev = d.next_free(exclude)
        if not dev:
            run.info(f"device limit reached (MAX_DEVICES); added {len(new)} of {k}")
            break
        new.append(dev)
        exclude.add(dev)
    if not new:
        return []
    run.say(f"adding {', '.join(new)}: containers created, started, then each NDR joins through the Leader")
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=len(new)) as pool:
        for dev, f in zip(new, [pool.submit(d.on, dev) for dev in new]):
            f.result()
    run.say(f"containers up after {time.monotonic() - t0:.1f} s")
    joined, _ = wait(lambda: set(new) <= set(view()["members"]), 60)
    run.check(f"{', '.join(new)} joined the swarm", joined, f"{time.monotonic() - t0:.1f} s after the request")
    return new


def wait_member(run, dev, since, timeout=60):
    back, _ = wait(lambda: dev in view()["members"], timeout)
    run.check(f"{dev} rejoins the swarm", back, f"{time.monotonic() - since:.1f} s after it came back" if back else "")


def new_leader(old_era, not_leader=None):
    def pred():
        v = view()
        return v if v["acting"] and v["era"] > old_era and v["leader"] != not_leader else None
    return pred


# ------------------------------------------------------------------------------------------- scenarios

def sc_participant_failure(run, **_):
    v = need_leader(run)
    v = ensure_members(run, 3)
    others = [m for m in v["members"] if m not in (v["leader"], v["replica"])]
    p = random.choice(others)
    run.say(f"cutting off {p} (a member, neither Leader nor Replica)")
    t0 = time.monotonic()
    act(run, "cut", p)
    dt = read_time()
    run.info(f"a federated read on the laptop took {dt:.1f} s while {p} hangs "
             f"(Orion-LD 1.12.0 waits 5 s for a silent source, finding F-B)")
    gone, _ = wait(lambda: p not in view()["members"], 30)
    run.check(f"the Leader evicts {p}", gone, f"{time.monotonic() - t0:.1f} s after the cut")
    if gone:
        run.metric("eviction", time.monotonic() - t0)
    wait_settled(run, t0, "cut")
    dt = read_time()
    run.check("federated reads are fast again", dt < 1.0, f"{dt * 1000:.0f} ms")
    lap = laptop_sees()
    run.check(f"the laptop still reads {p}'s records (copies on the Leader and Replica DDMs)", p in lap, f"sees {sorted(lap)}")
    run.say(f"restoring {p}")
    t1 = time.monotonic()
    act(run, "restore", p)
    wait_member(run, p, t1)
    wait_settled(run, t1, "return")
    verify(run)


def sc_replica_failure(run, **_):
    v = need_leader(run)
    v = ensure_members(run, 3)
    r = v["replica"]
    if not r:
        raise Abort("there is no Replica")
    run.say(f"cutting off the Replica {r}")
    t0 = time.monotonic()
    act(run, "cut", r)
    nv, _ = wait(lambda: (lambda x: x if x["acting"] and x["replica"] not in (None, r) and r not in x["members"] else None)(view()), 40)
    run.check("the Leader evicts the Replica and picks a new one", nv,
              f"{nv['replica']} after {time.monotonic() - t0:.1f} s" if nv else "not within 40 s")
    wait_settled(run, t0, "cut")
    lap = laptop_sees()
    run.check(f"the laptop still reads {r}'s records (copy on the Leader DDM)", r in lap, f"sees {sorted(lap)}")
    run.say(f"restoring {r}")
    t1 = time.monotonic()
    act(run, "restore", r)
    wait_member(run, r, t1)
    wait_settled(run, t1, "return")
    verify(run)


def _leader_loss(run, how):
    v = need_leader(run)
    v = ensure_members(run, 3)
    lead, rep = v["leader"], v["replica"]
    run.say(f"{'cutting off' if how == 'cut' else 'switching off'} the Leader {lead}")
    t0 = time.monotonic()
    act(run, how, lead)
    nv, _ = wait(new_leader(v["era"], lead), 40)
    dt = time.monotonic() - t0
    run.check("another member takes the lock", nv, f"{nv['leader']} for era {nv['era']}, {dt:.1f} s after the loss" if nv else "none within 40 s")
    if not nv:
        return
    run.metric("takeover", dt)
    run.check(f"the Replica {rep} is the one that takes over", nv["leader"] == rep, f"got {nv['leader']}")
    wait_settled(run, t0, "loss")
    lap = laptop_sees()
    run.check(f"the laptop still reads {lead}'s records (copy on the new Leader's DDM)", lead in lap, f"sees {sorted(lap)}")
    run.say(f"bringing {lead} back")
    t1 = time.monotonic()
    act(run, "restore" if how == "cut" else "on", lead)
    wait_member(run, lead, t1)
    after = view()
    run.check(f"{lead} accepts the new era and does not lead", after["leader"] != lead, f"leader {after['leader']}, era {after['era']}")
    wait_settled(run, t1, "return")
    verify(run)


def sc_leader_failure(run, **_):
    _leader_loss(run, "cut")


def sc_leader_off(run, **_):
    _leader_loss(run, "off")


def sc_forced_election(run, **_):
    v = need_leader(run)
    v = ensure_members(run, 3)
    run.say(f"the Leader {v['leader']} resigns the lock of era {v['era']}")
    t0 = time.monotonic()
    code, body = ctl.agent_post(v["leader"], "/lock/resign", {})
    if code != 200:
        raise Abort(f"resign refused: {body}")
    nv, _ = wait(new_leader(v["era"], v["leader"]), 30)
    dt = time.monotonic() - t0
    run.check("the members elect a new Leader", nv, f"{nv['leader']} for era {nv['era']} after {dt:.1f} s" if nv else "none within 30 s")
    if not nv:
        return
    run.metric("election", dt)
    run.info(f"the Replica {v['replica']} stood first (mock rule) and {'won' if nv['leader'] == v['replica'] else 'did not win'}")
    wait_settled(run, t0, "election")
    verify(run)


def sc_handover(run, device=None, **_):
    v = need_leader(run)
    v = ensure_members(run, 2)
    candidates = [m for m in v["members"] if m != v["leader"]]
    target = device if device in candidates else random.choice(candidates)
    run.say(f"handing the lock over from {v['leader']} to {target}")
    t0 = time.monotonic()
    code, body = ctl.agent_post(v["leader"], "/lock/handover", {"leader": target})
    if code != 200 or not (body.get("handover") or {}).get("ok"):
        raise Abort(f"hand-over refused: {body}")
    nv, _ = wait(lambda: (lambda x: x if x["acting"] and x["leader"] == target else None)(view()), 20)
    dt = time.monotonic() - t0
    run.check(f"{target} holds the lock", nv, f"era {nv['era']} after {dt:.2f} s" if nv else "")
    run.metric("hand-over", dt)
    wait_settled(run, t0, "hand-over")
    verify(run)


def sc_double_failure(run, **_):
    v = need_leader(run)
    v = ensure_members(run, 5)
    lead, rep = v["leader"], v["replica"]
    run.say(f"cutting off the Leader {lead} and the Replica {rep} at the same time "
            f"({len(v['members']) - 2} of {len(v['members'])} members remain, a majority)")
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda d: act(run, "cut", d), [lead, rep]))
    nv, _ = wait(new_leader(v["era"], lead), 60)
    dt = time.monotonic() - t0
    ok = run.check("a third member takes the lock", nv and nv["leader"] not in (lead, rep),
                   f"{nv['leader']} for era {nv['era']} after {dt:.1f} s" if nv else "none within 60 s")
    if not ok:
        return
    run.metric("takeover", dt)
    wait_settled(run, t0, "double loss")
    lap = laptop_sees()
    survivors = [m for m in v["members"] if m not in (lead, rep)]
    run.check("the laptop reads every surviving member's records", set(survivors) <= lap, f"sees {sorted(lap)}")
    lost = sorted({lead, rep} - lap)
    if lost:
        run.info(f"records of {', '.join(lost)} unreadable while away: each device's records have two copies, on the "
                 "Leader and Replica DDMs, and both were lost")
    readable = sorted({lead, rep} & lap)
    if readable:
        ages = kpi_ages(readable)
        run.info(f"records of {', '.join(readable)} still readable, from older copies: a DDM that was Leader or Replica "
                 f"in an earlier era keeps its copies (deletions are not copied, F-D). Their last life-sign is "
                 + ", ".join(f"{d} {ages.get(d, '?')} s old" for d in readable) + ": stale until they return")
    run.say(f"restoring {lead} and {rep}")
    t1 = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda d: act(run, "restore", d), [lead, rep]))
    for d in (lead, rep):
        wait_member(run, d, t1)
    wait_settled(run, t1, "return")
    lap = laptop_sees()
    run.check(f"the records of {lead} and {rep} are readable again", {lead, rep} <= lap, f"sees {sorted(lap)}")
    verify(run)


def sc_scale_out(run, count=2, **_):
    v = need_leader(run)
    n0 = len(v["members"])
    t0 = time.monotonic()
    new = add_devices(run, count)
    if not new:
        raise Abort("no device could be added")
    s = wait_settled(run, t0, "additions")
    if s:
        n = len(s["members"])
        run.check(f"the plan grew from {n0} to {n} members", s["plan"] == (n + n * (n - 1) + n, (n - 1) + 2 * n),
                  f"{s['plan'][0]} = n + n(n-1) + n registrations, {s['plan'][1]} = (n-1) + 2n copy subscriptions")
    verify(run)


def sc_scale_in(run, count=2, **_):
    v = need_leader(run)
    victims = sorted((m for m in v["members"] if m != v["leader"]), key=C.device_number)[-count:]
    if len(v["members"]) - len(victims) < 2:
        victims = victims[:max(0, len(v["members"]) - 2)]
    if not victims:
        raise Abort("not enough members to remove any (at least 2 stay)")
    for dev in victims:
        run.say(f"removing {dev}: it leaves the swarm, then its device is deleted")
        t0 = time.monotonic()
        ans = dc().remove(dev)
        run.check(f"{dev} left on purpose", ans and ans.get("ok"), (ans or {}).get("error", ""))
        gone, _ = wait(lambda: dev not in view()["members"], 15)
        run.check(f"{dev} is no longer a member", gone, f"{time.monotonic() - t0:.1f} s")
        wait_settled(run, t0, f"removal of {dev}")
    verify(run)


def sc_leader_leaves(run, **_):
    v = need_leader(run)
    v = ensure_members(run, 3)
    lead = v["leader"]
    run.say(f"removing the Leader {lead}: it hands the lock over, leaves the swarm, then its device is deleted")
    t0 = time.monotonic()
    ans = dc().remove(lead)
    run.check(f"{lead} handed over and left", ans and ans.get("ok"), (ans or {}).get("error", ""))
    nv, _ = wait(new_leader(v["era"], lead), 20)
    run.check("another member holds the lock", nv, f"{nv['leader']} for era {nv['era']}" if nv else "")
    wait_settled(run, t0, "departure")
    verify(run)


def sc_rolling_restart(run, **_):
    v = need_leader(run)
    order = [m for m in v["members"] if m != v["leader"]] + [v["leader"]]
    for dev in order:
        cur = view()
        run.say(f"switching {dev} off{' (the Leader)' if dev == cur['leader'] else ''}")
        t0 = time.monotonic()
        act(run, "off", dev)
        if dev == cur["leader"]:
            nv, _ = wait(new_leader(cur["era"], dev), 40)
            run.check("another member takes the lock", nv, f"{nv['leader']} after {time.monotonic() - t0:.1f} s" if nv else "")
        gone, _ = wait(lambda: dev not in view()["members"], 40)
        run.check(f"{dev} evicted", gone, f"{time.monotonic() - t0:.1f} s")
        run.say(f"switching {dev} on")
        t1 = time.monotonic()
        act(run, "on", dev)
        wait_member(run, dev, t1)
        wait_settled(run, t1, f"restart of {dev}")
    verify(run)


SCENARIOS = {
    "participant-failure": sc_participant_failure, "replica-failure": sc_replica_failure,
    "leader-failure": sc_leader_failure, "leader-off": sc_leader_off, "forced-election": sc_forced_election,
    "handover": sc_handover, "double-failure": sc_double_failure, "scale-out": sc_scale_out,
    "scale-in": sc_scale_in, "leader-leaves": sc_leader_leaves, "rolling-restart": sc_rolling_restart,
}
FULL = ["participant-failure", "replica-failure", "leader-failure", "forced-election", "handover",
        ("scale-out", {"count": 2}), "double-failure", ("scale-in", {"count": 2})]


# ------------------------------------------------------------------------------------------- running

def run_one(name, **params):
    run = Run(name)
    title = next(c["title"] for c in CATALOGUE if c["name"] == name)
    print(f"\n=== {title} ({name}) " + "=" * max(3, 70 - len(title) - len(name)), flush=True)
    try:
        SCENARIOS[name](run, **params)
    except Abort as e:
        run.check(f"scenario could run: {e}", False)
    except (KeyboardInterrupt, SystemExit):
        cleanup(run)
        raise
    except Exception as e:  # noqa: BLE001 - reported as a failure
        run.check(f"scenario raised {e.__class__.__name__}: {e}", False)
        cleanup(run)
    print(f"RESULT {'PASS' if run.ok() else 'FAIL'}  {run.summary()}", flush=True)
    return run


def cleanup(run):
    """Bring back what this scenario cut off or switched off."""
    for dev, how in list(run.touched):
        try:
            print(f"          cleaning up: {'restoring' if how == 'cut' else 'switching on'} {dev}", flush=True)
            act(run, "restore" if how == "cut" else "on", dev)
        except Exception as e:  # noqa: BLE001
            print(f"          could not bring {dev} back: {e}", flush=True)


def _stop(*_):
    raise KeyboardInterrupt


def main():
    p = argparse.ArgumentParser(prog="scenario", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    ls = sub.add_parser("list", help="the scenarios")
    ls.add_argument("--json", action="store_true")
    r = sub.add_parser("run", help="run one scenario, or 'full' for all of them")
    r.add_argument("name", choices=[c["name"] for c in CATALOGUE])
    r.add_argument("--count", type=int, default=2, help="scale-out / scale-in: how many devices")
    r.add_argument("--device", help="handover: the new Leader")
    args = p.parse_args()
    if args.cmd == "list":
        if args.json:
            print(json.dumps(CATALOGUE))
        else:
            for c in CATALOGUE:
                print(f"{c['name']:20} {c['title']} (~{c['minutes']} min)\n{'':20} {c['about']}\n")
        return
    signal.signal(signal.SIGTERM, _stop)  # "Stop" in the console: clean up like Ctrl-C
    try:
        if args.name == "full":
            runs = []
            for item in FULL:
                name, params = (item, {}) if isinstance(item, str) else item
                runs.append(run_one(name, **params))
            print("\n=== Summary " + "=" * 60)
            for r_ in runs:
                print(f"  {'PASS' if r_.ok() else 'FAIL'}  {r_.summary()}")
            ok = all(r_.ok() for r_ in runs)
            print(f"RESULT {'PASS' if ok else 'FAIL'}  full: {sum(r_.ok() for r_ in runs)}/{len(runs)} scenarios passed")
        else:
            params = {"count": max(1, args.count)} if args.name in ("scale-out", "scale-in") else {}
            if args.name == "handover" and args.device:
                params["device"] = args.device
            ok = run_one(args.name, **params).ok()
    except KeyboardInterrupt:
        print("RESULT FAIL  stopped before the end (devices this scenario touched were brought back)", flush=True)
        sys.exit(1)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
