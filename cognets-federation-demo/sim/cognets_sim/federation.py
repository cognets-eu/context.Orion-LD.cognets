"""CSR federation and copy management for the CogNets broker layer.

THIS is the part of the demo that is meant to survive into the real integration
(as logic inside the DDM part / the DRM on duty). Everything else in cognets_sim
is a mock of a block owned elsewhere.

Model (per Full device: one NDS broker and one DDM broker, both Orion-LD):

  Copies (replication, durability) - NGSI-LD subscriptions whose notification
  endpoint is the target broker's Orion-LD extension /ngsi-ld/ex/v1/notify,
  which upserts the notified entities. No application code in the data path.
      swarm copy   Leader DDM -> DDM of every other member     (SWARM_TYPES,
                   only records with issuedBy == Leader: echo suppression)
      device copy  NDS of every member -> Leader DDM, Replica DDM (DEVICE_TYPES)

  Federation (discovery and reads of what is not held locally) - read-only
  context source registrations: mode inclusive, operations retrieveOps,
  management.localOnly (the source answers from its own data, no cascading),
  hostAlias = the source's -brokerId (loop detection through the Via header).
      local   NDS of every member -> DDM of the same device   (SWARM_TYPES)
      mesh    DDM of every member -> DDM of every other member (DEVICE_TYPES)
      laptop  laptop broker -> DDM of every member             (SWARM + DEVICE)

  Writes are never forwarded: every block writes its own local broker.

The reconciler is idempotent: it computes the desired objects from
(members, leader, replica), lists what each broker actually holds under the
managed id prefixes, and creates/retires the difference. It runs on every role or
membership change and periodically (anti-entropy). Brokers it cannot reach are
skipped and fixed on a later pass. When a copy subscription is created, the
target is backfilled through the same /ex/v1/notify path, because a new
subscription only delivers future changes.

Objects are never deleted at once, they are RETIRED in two phases (finding F-N):
Orion-LD 1.12.0 crashes when a subscription (or registration) is deleted while a
notification (or forwarded request) through it is still waiting for a hung peer -
which is exactly the situation when a device is evicted. Phase 1 neutralises the
object with a PATCH (subscription: isActive=false; registration: its types are
replaced by a placeholder type nothing asks for), so no new request uses it; the
item stays in Orion-LD's cache. Phase 2, at least RETIRE_GRACE_S later - after any
in-flight request has run into Orion-LD's 5 s limit - deletes it. The retirement
time is kept in the object's description, so the reconciler stays stateless and
any Leader can finish a retirement started by another. An object that is needed
again while retired (a device rejoining quickly) is simply revived.
"""

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from . import ngsild
from .config import DEVICE_TYPES, SWARM_TYPES

log = logging.getLogger("federation")

REG_PREFIX = "urn:ngsi-ld:ContextSourceRegistration:cognets:csr:"
SUB_PREFIX = "urn:ngsi-ld:Subscription:cognets:copy:"

RETIRED = "RETIRED"           # description prefix of an object in phase 1 of its retirement
RETIRED_TYPE = "RetiredRegistration"
RETIRE_GRACE_S = 7            # > the ~5 s Orion-LD keeps a notification / forwarded request waiting


def is_retired(obj):
    return (obj.get("description") or "").startswith(RETIRED)


def retired_age_s(obj):
    try:
        return ngsild.age_s(obj["description"].split()[1])
    except (IndexError, ValueError, KeyError):
        return RETIRE_GRACE_S + 1  # unreadable marker: old enough


def retire_mark(obj):
    return f"{RETIRED} {ngsild.now_iso()} | {obj.get('description', '')}"


def active(objs):
    """Managed objects that are in service (not being retired)."""
    return [o for o in (objs or []) if not is_retired(o)]

# Per-registration fault handling as foreseen by NGSI-LD. Orion-LD 1.12.0 accepts these
# fields but does not apply them when forwarding (see README, finding F-B).
REG_MANAGEMENT = {"localOnly": True, "timeout": 1000, "cooldown": 10000}


def registration(src, dst, dst_url, types, purpose):
    return {
        "id": f"{REG_PREFIX}{src}:{dst}",
        "type": "ContextSourceRegistration",
        "description": f"CogNets CSR ({purpose}): {src} reads {dst}",
        "information": [{"entities": [{"type": t} for t in types]}],
        "endpoint": dst_url,
        "mode": "inclusive",
        "operations": ["retrieveOps"],
        "hostAlias": dst,
        "management": dict(REG_MANAGEMENT),
    }


def copy_subscription(kind, src, dst, dst_url, types, origin=None):
    sub = {
        "id": f"{SUB_PREFIX}{kind}:{src}:{dst}",
        "type": "Subscription",
        "description": f"CogNets copy ({kind} records): {src} -> {dst}",
        "entities": [{"type": t} for t in types],
        # No 'attributes' list on purpose: the whole entity travels, so attributes
        # added later are copied too (fixed lists silently drop them).
        "notification": {"endpoint": {"uri": dst_url.rstrip("/") + ngsild.NOTIFY, "accept": "application/json"}},
    }
    if origin:
        # Echo suppression: forward only records this device issued itself. A copy that
        # arrives from another Leader (e.g. while an old Leader's subscriptions are not yet
        # cleaned up after a failover) is never forwarded again, so copies cannot ping-pong.
        # The quotes MUST be URL-encoded (%22): Orion-LD 1.12.0 accepts a literal "..." with
        # 201 but never matches it and then renders invalid JSON on GET /subscriptions (F-I).
        sub["q"] = f"issuedBy==%22{origin}%22"
    return sub


@dataclass
class Plan:
    registrations: dict = field(default_factory=dict)   # broker name -> {id: payload}
    subscriptions: dict = field(default_factory=dict)   # broker name -> {id: payload}

    def add_reg(self, broker, payload):
        self.registrations.setdefault(broker, {})[payload["id"]] = payload

    def add_sub(self, broker, payload):
        self.subscriptions.setdefault(broker, {})[payload["id"]] = payload

    def counts(self):
        regs = sum(len(v) for v in self.registrations.values())
        subs = sum(len(v) for v in self.subscriptions.values())
        return regs, subs


def desired_plan(cfg, members, leader, replica):
    """The federation objects every broker should hold for this membership and these roles."""
    plan = Plan()
    members = [m for m in members if cfg.has(m)]
    for d in members:
        dev = cfg.device(d)
        plan.add_reg(f"{d}-nds", registration(f"{d}-nds", f"{d}-ddm", dev.ddm, SWARM_TYPES, "local"))
        for o in members:
            if o != d:
                plan.add_reg(f"{d}-ddm", registration(f"{d}-ddm", f"{o}-ddm", cfg.device(o).ddm, DEVICE_TYPES, "mesh"))
        plan.add_reg("laptop-broker", registration("laptop-broker", f"{d}-ddm", dev.ddm, SWARM_TYPES + DEVICE_TYPES, "laptop"))
        for holder in dict.fromkeys(h for h in (leader, replica) if h in members):
            plan.add_sub(f"{d}-nds", copy_subscription("device", f"{d}-nds", f"{holder}-ddm", cfg.device(holder).ddm, DEVICE_TYPES))
    if leader in members:
        for o in members:
            if o != leader:
                plan.add_sub(f"{leader}-ddm", copy_subscription("swarm", f"{leader}-ddm", f"{o}-ddm", cfg.device(o).ddm,
                                                                SWARM_TYPES, origin=leader))
    return plan


def _reg_key(reg):
    types = sorted(e.get("type") for i in reg.get("information", []) for e in i.get("entities", []))
    return reg.get("endpoint"), tuple(types)


def _sub_key(sub):
    types = sorted(e.get("type") for e in sub.get("entities", []))
    return sub.get("notification", {}).get("endpoint", {}).get("uri"), tuple(types), sub.get("q")


@dataclass
class Report:
    created: list = field(default_factory=list)
    revived: list = field(default_factory=list)
    retired: list = field(default_factory=list)
    deleted: list = field(default_factory=list)
    unreachable: list = field(default_factory=list)
    errors: list = field(default_factory=list)
    backfilled: dict = field(default_factory=dict)  # target broker -> number of entities pushed

    def changed(self):
        return bool(self.created or self.revived or self.retired or self.deleted)

    def summary(self):
        return (f"created {len(self.created)}, revived {len(self.revived)}, retired {len(self.retired)}, "
                f"deleted {len(self.deleted)}, backfilled {sum(self.backfilled.values())} entities, "
                f"unreachable {sorted(set(self.unreachable))}")


def _apply_broker(cfg, name, want_regs, want_subs, report):
    """Make one broker hold exactly the managed objects of the plan. Returns created/revived copy subs."""
    b = ngsild.Broker(name, cfg.broker_url(name), cfg.context_url, timeout=(0.7, 1.5))
    try:
        have_regs = {g["id"]: g for g in b.list_registrations(REG_PREFIX)}
        have_subs = {s["id"]: s for s in b.list_subscriptions(SUB_PREFIX)}
    except ngsild.BrokerError:
        report.unreachable.append(name)
        return []
    new_subs = []
    try:
        for rid, g in have_regs.items():
            want = want_regs.get(rid)
            if is_retired(g):
                if want is not None:                       # needed again: revive
                    b.patch_registration(rid, {"information": want["information"], "description": want["description"]})
                    report.revived.append(rid)
                elif retired_age_s(g) > RETIRE_GRACE_S:   # phase 2
                    b.delete_registration(rid)
                    report.deleted.append(rid)
            elif want is None or _reg_key(g) != _reg_key(want):  # phase 1
                b.patch_registration(rid, {"information": [{"entities": [{"type": RETIRED_TYPE}]}],
                                           "description": retire_mark(g)})
                report.retired.append(rid)
        for rid, g in want_regs.items():
            if rid not in have_regs:
                b.create_registration(g)
                report.created.append(rid)
        for sid, s in have_subs.items():
            want = want_subs.get(sid)
            if is_retired(s):
                if want is not None:
                    b.patch_subscription(sid, {"isActive": True, "description": want["description"]})
                    report.revived.append(sid)
                    new_subs.append((name, want))          # it missed changes while retired: backfill
                elif retired_age_s(s) > RETIRE_GRACE_S:
                    b.delete_subscription(sid)
                    report.deleted.append(sid)
            elif want is None or _sub_key(s) != _sub_key(want):
                b.patch_subscription(sid, {"isActive": False, "description": retire_mark(s)})
                report.retired.append(sid)
        for sid, s in want_subs.items():
            if sid not in have_subs:
                b.create_subscription(s)
                report.created.append(sid)
                new_subs.append((name, s))
    except ngsild.BrokerError as e:
        report.errors.append(str(e))
    return new_subs


def reconcile(cfg, members, leader, replica):
    plan = desired_plan(cfg, members, leader, replica)
    report = Report()
    names = cfg.all_broker_names(extra=members)   # listed devices + members added at run time
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        futures = [pool.submit(_apply_broker, cfg, n, plan.registrations.get(n, {}), plan.subscriptions.get(n, {}), report)
                   for n in names]
        created = [s for f in futures for s in f.result()]
    if created:
        _backfill(cfg, created, members, leader, replica, report)
    return plan, report


def _fetch(cfg, broker_name, types):
    b = ngsild.Broker(broker_name, cfg.broker_url(broker_name), cfg.context_url, timeout=(0.7, 3.0))
    return b.query(types, local=True)


def _push(cfg, target, entities, report):
    if not entities:
        return
    b = ngsild.Broker(target, cfg.broker_url(target), cfg.context_url, timeout=(0.7, 5.0))
    b.push_notification(entities)
    report.backfilled[target] = report.backfilled.get(target, 0) + len(entities)


def _backfill(cfg, created_subs, members, leader, replica, report):
    """Bring a new copy target up to date: a subscription only delivers future changes.

    swarm copy  -> everything the Leader's DDM holds (it is authoritative for swarm records)
    device copy -> first the other holders' copies (the only place where the records of a
                   lost device survive), then the source NDS (authoritative, freshest - last wins)
    """
    holders = [h for h in dict.fromkeys((leader, replica)) if h in members]
    done_holder_sync = set()
    alive = {}
    for src, sub in created_subs:
        target = sub["id"].rsplit(":", 1)[1]
        kind = sub["id"][len(SUB_PREFIX):].split(":", 1)[0]
        if target not in alive:  # a member that is cut off (not yet evicted) must not hold up the others
            alive[target] = ngsild.Broker(target, cfg.broker_url(target), cfg.context_url).alive()
        if not alive[target]:
            report.unreachable.append(target)
            continue
        try:
            if kind == "swarm":
                _push(cfg, target, _fetch(cfg, src, SWARM_TYPES), report)
            else:
                if target not in done_holder_sync:
                    done_holder_sync.add(target)
                    for h in holders:
                        if f"{h}-ddm" != target:
                            try:
                                _push(cfg, target, _fetch(cfg, f"{h}-ddm", DEVICE_TYPES), report)
                            except ngsild.BrokerError as e:
                                report.errors.append(f"backfill from {h}-ddm: {e}")
                _push(cfg, target, _fetch(cfg, src, DEVICE_TYPES), report)
        except ngsild.BrokerError as e:
            report.errors.append(f"backfill {src} -> {target}: {e}")


def managed_objects(cfg, timeout=(0.5, 1.5), extra=()):
    """What every broker currently holds under the managed prefixes, retired ones included (for swarmctl)."""
    def one(name):
        b = ngsild.Broker(name, cfg.broker_url(name), cfg.context_url, timeout=timeout)
        try:
            return name, b.list_registrations(REG_PREFIX), b.list_subscriptions(SUB_PREFIX)
        except ngsild.BrokerError:
            return name, None, None
    names = cfg.all_broker_names(extra=extra)
    with ThreadPoolExecutor(max_workers=len(names)) as pool:
        return {n: (regs, subs) for n, regs, subs in pool.map(one, names)}
