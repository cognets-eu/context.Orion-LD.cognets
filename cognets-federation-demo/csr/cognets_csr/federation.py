"""Federation and copy management between the Orion-LD brokers of a CogNets swarm.

This is the logic of the Context Source Registry. It depends only on the NGSI-LD API of the
brokers and on its input, the swarm state: who the members are, where their brokers are, and
who is Leader and Replica (class Swarm below). service.py puts an HTTP API and the Leader
fencing around it.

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
      local     NDS of every member -> DDM of the same device   (SWARM_TYPES)
      mesh      DDM of every member -> DDM of every other member (DEVICE_TYPES)
      observer  observer broker -> DDM of every member           (SWARM + DEVICE)

  Writes are never forwarded: every block writes its own local broker.

The reconciler is idempotent: it computes the desired objects from the swarm state,
lists what each broker actually holds under the managed id prefixes, and creates/retires
the difference. It runs on every change of the swarm state and periodically (anti-entropy).
Brokers it cannot reach are skipped and fixed on a later pass. When a copy subscription is
created, the target is backfilled through the same /ex/v1/notify path, because a new
subscription only delivers future changes. A backfill that cannot be done at once (the target
does not answer, a read fails, the pass is stopped) stays owed and is done by a later pass.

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
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field

from . import ngsild, settings

log = logging.getLogger("federation")

REG_PREFIX = "urn:ngsi-ld:ContextSourceRegistration:cognets:csr:"
SUB_PREFIX = "urn:ngsi-ld:Subscription:cognets:copy:"

RETIRED = "RETIRED"           # description prefix of an object in phase 1 of its retirement
RETIRED_TYPE = "RetiredRegistration"
RETIRE_GRACE_S = settings.RETIRE_GRACE_S

# Per-registration fault handling as foreseen by NGSI-LD. Orion-LD 1.12.0 accepts these
# fields but does not apply them when forwarding (finding F-B).
REG_MANAGEMENT = {"localOnly": True, "timeout": 1000, "cooldown": 10000}

# A broker id is the broker's -brokerId: it becomes the hostAlias of the registrations that
# point at it and a ':'-separated part of the managed object ids.
BROKER_ID = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class InvalidSwarm(ValueError):
    """The swarm state given to the CSR is not usable; the message says which field."""


class Fenced(Exception):
    """Raised by a guard: this CSR may no longer act (lease lapsed, or its device no longer leads)."""


# ---------------------------------------------------------------------------- input: the swarm state

def _text(raw, key, where, required=True):
    v = raw.get(key)
    if v is None or v == "":
        if required:
            raise InvalidSwarm(f"{where}: '{key}' is required")
        return None
    if not isinstance(v, str):
        raise InvalidSwarm(f"{where}: '{key}' must be a string")
    return v


def _url(raw, key, where):
    v = _text(raw, key, where)
    if not v.startswith(("http://", "https://")):
        raise InvalidSwarm(f"{where}: '{key}' must be an http(s) URL, the root of the broker (e.g. http://dev1-nds:1026)")
    return v.rstrip("/")


def _broker_id(value, key, where):
    if not BROKER_ID.match(value):
        raise InvalidSwarm(f"{where}: {key} '{value}' must match [A-Za-z0-9._-]{{1,64}} and equal the broker's -brokerId"
                           + ("" if key == "id" else f"; set '{key}' explicitly when the device id cannot be used in it"))
    return value


@dataclass(frozen=True)
class Member:
    """A Full device of the swarm and its two brokers."""
    id: str
    nds: str        # URL of its NDS broker
    ddm: str        # URL of its DDM broker
    nds_id: str     # -brokerId of the NDS (default "<id>-nds")
    ddm_id: str     # -brokerId of the DDM (default "<id>-ddm")

    @classmethod
    def from_json(cls, raw, where):
        if not isinstance(raw, dict):
            raise InvalidSwarm(f"{where}: must be an object with id, nds and ddm")
        dev = _text(raw, "id", where)
        where = f"member '{dev}'"
        return cls(dev, _url(raw, "nds", where), _url(raw, "ddm", where),
                   _broker_id(_text(raw, "ndsBrokerId", where, False) or f"{dev}-nds", "ndsBrokerId", where),
                   _broker_id(_text(raw, "ddmBrokerId", where, False) or f"{dev}-ddm", "ddmBrokerId", where))

    def to_json(self):
        return {"id": self.id, "nds": self.nds, "ddm": self.ddm, "ndsBrokerId": self.nds_id, "ddmBrokerId": self.ddm_id}


@dataclass(frozen=True)
class Observer:
    """A broker outside the swarm that reads it through federation only (a Terminal device: laptop, dashboard)."""
    id: str         # its -brokerId
    url: str

    @classmethod
    def from_json(cls, raw, where):
        if not isinstance(raw, dict):
            raise InvalidSwarm(f"{where}: must be an object with id and url")
        return cls(_broker_id(_text(raw, "id", where), "id", where), _url(raw, "url", where))

    def to_json(self):
        return {"id": self.id, "url": self.url}


@dataclass(frozen=True)
class Swarm:
    """What the CSR needs to know: produced by the lock (era, Leader, Replica) and the DRM duty (members)."""
    era: int = 0
    leader: str = None
    replica: str = None
    members: tuple = ()
    observers: tuple = ()

    @classmethod
    def from_json(cls, raw):
        if not isinstance(raw, dict):
            raise InvalidSwarm("the swarm state must be a JSON object")
        era = raw.get("era", 0)
        if isinstance(era, bool) or not isinstance(era, int) or era < 0:
            raise InvalidSwarm("'era' must be an integer >= 0")
        for key in ("members", "observers"):
            if not isinstance(raw.get(key, []), list):
                raise InvalidSwarm(f"'{key}' must be a list")
        members = tuple(sorted((Member.from_json(m, f"members[{i}]") for i, m in enumerate(raw.get("members", []))),
                               key=lambda m: m.id))
        observers = tuple(sorted((Observer.from_json(o, f"observers[{i}]") for i, o in enumerate(raw.get("observers", []))),
                                 key=lambda o: o.id))
        ids = [m.id for m in members]
        if len(set(ids)) != len(ids):
            raise InvalidSwarm("'members': the same device id is listed twice")
        brokers = [b for m in members for b in (m.nds_id, m.ddm_id)] + [o.id for o in observers]
        if len(set(brokers)) != len(brokers):
            raise InvalidSwarm("the same broker id is used twice: every NDS, DDM and observer broker needs its own")
        return cls(era, _text(raw, "leader", "swarm", False), _text(raw, "replica", "swarm", False), members, observers)

    def to_json(self):
        return {"era": self.era, "leader": self.leader, "replica": self.replica,
                "members": [m.to_json() for m in self.members], "observers": [o.to_json() for o in self.observers]}

    def member(self, dev_id):
        return next((m for m in self.members if m.id == dev_id), None)

    def holders(self):
        """The members whose DDM holds the copies of every device's records: the Leader and the Replica."""
        return [m for m in (self.member(h) for h in dict.fromkeys((self.leader, self.replica))) if m]

    def brokers(self):
        """broker id -> URL, for every broker the federation of this swarm touches."""
        out = {}
        for m in self.members:
            out[m.nds_id], out[m.ddm_id] = m.nds, m.ddm
        for o in self.observers:
            out[o.id] = o.url
        return out


# ---------------------------------------------------------------------------- the managed objects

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
        sub["q"] = f"{settings.ORIGIN_ATTR}==%22{origin}%22"
    return sub


@dataclass
class Plan:
    registrations: dict = field(default_factory=dict)   # broker id -> {object id: payload}
    subscriptions: dict = field(default_factory=dict)   # broker id -> {object id: payload}
    copies: dict = field(default_factory=dict)          # subscription id -> (kind, source broker id, target broker id)

    def add_reg(self, broker, payload):
        self.registrations.setdefault(broker, {})[payload["id"]] = payload

    def add_sub(self, kind, src, dst, payload):
        self.subscriptions.setdefault(src, {})[payload["id"]] = payload
        self.copies[payload["id"]] = (kind, src, dst)

    def counts(self):
        regs = sum(len(v) for v in self.registrations.values())
        subs = sum(len(v) for v in self.subscriptions.values())
        return regs, subs


def desired_plan(swarm):
    """The federation objects every broker should hold for this swarm state."""
    plan = Plan()
    holders = swarm.holders()
    for m in swarm.members:
        plan.add_reg(m.nds_id, registration(m.nds_id, m.ddm_id, m.ddm, settings.SWARM_TYPES, "local"))
        for o in swarm.members:
            if o.id != m.id:
                plan.add_reg(m.ddm_id, registration(m.ddm_id, o.ddm_id, o.ddm, settings.DEVICE_TYPES, "mesh"))
        for obs in swarm.observers:
            plan.add_reg(obs.id, registration(obs.id, m.ddm_id, m.ddm, settings.SWARM_TYPES + settings.DEVICE_TYPES, "observer"))
        for h in holders:
            plan.add_sub("device", m.nds_id, h.ddm_id,
                         copy_subscription("device", m.nds_id, h.ddm_id, h.ddm, settings.DEVICE_TYPES))
    leader = swarm.member(swarm.leader)
    if leader:
        for o in swarm.members:
            if o.id != leader.id:
                plan.add_sub("swarm", leader.ddm_id, o.ddm_id,
                             copy_subscription("swarm", leader.ddm_id, o.ddm_id, o.ddm, settings.SWARM_TYPES, origin=leader.id))
    return plan


def discover(swarm, entity_type):
    """Which brokers hold entities of this type: the registry read as a phone book."""
    sources = []
    if entity_type in settings.SWARM_TYPES:
        cls = "swarm"
        for m in swarm.members:   # every DDM holds every swarm record; the Leader's is where they are written
            sources.append({"broker": m.ddm_id, "url": m.ddm, "device": m.id, "holds": "all",
                            "role": "origin" if m.id == swarm.leader else "copy"})
    elif entity_type in settings.DEVICE_TYPES:
        cls = "device"
        for m in swarm.holders():  # the copies of every device's records
            sources.append({"broker": m.ddm_id, "url": m.ddm, "device": m.id, "holds": "all", "role": "copy"})
        for m in swarm.members:    # each NDS holds the records of its own device only
            sources.append({"broker": m.nds_id, "url": m.nds, "device": m.id, "holds": "own", "role": "origin"})
    else:
        cls = None
    return {"type": entity_type, "class": cls, "era": swarm.era, "sources": sources}


# ---------------------------------------------------------------------------- reconcile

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
    empty: list = field(default_factory=list)       # brokers that answered and hold no managed object at all
    backfilled: dict = field(default_factory=dict)  # target broker -> number of entities pushed
    pending: list = field(default_factory=list)     # copy subscriptions whose target is still owed its backfill

    def changed(self):
        return bool(self.created or self.revived or self.retired or self.deleted or self.backfilled)

    def summary(self):
        return (f"created {len(self.created)}, revived {len(self.revived)}, retired {len(self.retired)}, "
                f"deleted {len(self.deleted)}, backfilled {sum(self.backfilled.values())} entities, "
                f"unreachable {sorted(set(self.unreachable))}")


def _apply_broker(name, url, context_url, want_regs, want_subs, report, guard, pending):
    """Make one broker hold exactly the managed objects of the plan.

    `guard` is called before every change and raises Fenced when this CSR may no longer act.
    The id of every copy subscription that is created or revived is added to `pending` at that
    moment: its target is owed a backfill, whatever happens to the rest of the pass.
    """
    b = ngsild.Broker(name, url, context_url, timeout=(0.7, 1.5))
    try:
        have_regs = {g["id"]: g for g in b.list_registrations(REG_PREFIX)}
        have_subs = {s["id"]: s for s in b.list_subscriptions(SUB_PREFIX)}
    except ngsild.BrokerError:
        report.unreachable.append(name)
        return
    if not (have_regs or have_subs or want_regs or want_subs):
        report.empty.append(name)
        return
    try:
        for rid, g in have_regs.items():
            want = want_regs.get(rid)
            if is_retired(g):
                if want is not None:                       # needed again: revive
                    guard()
                    b.patch_registration(rid, {"information": want["information"], "description": want["description"]})
                    report.revived.append(rid)
                elif retired_age_s(g) > RETIRE_GRACE_S:   # phase 2
                    guard()
                    b.delete_registration(rid)
                    report.deleted.append(rid)
            elif want is None or _reg_key(g) != _reg_key(want):  # phase 1
                guard()
                b.patch_registration(rid, {"information": [{"entities": [{"type": RETIRED_TYPE}]}],
                                           "description": retire_mark(g)})
                report.retired.append(rid)
        for rid, g in want_regs.items():
            if rid not in have_regs:
                guard()
                b.create_registration(g)
                report.created.append(rid)
        for sid, s in have_subs.items():
            want = want_subs.get(sid)
            if is_retired(s):
                if want is not None:
                    guard()
                    b.patch_subscription(sid, {"isActive": True, "description": want["description"]})
                    report.revived.append(sid)
                    pending.add(sid)                       # it missed changes while retired: backfill
                elif retired_age_s(s) > RETIRE_GRACE_S:
                    guard()
                    b.delete_subscription(sid)
                    report.deleted.append(sid)
            elif want is None or _sub_key(s) != _sub_key(want):
                guard()
                b.patch_subscription(sid, {"isActive": False, "description": retire_mark(s)})
                report.retired.append(sid)
        for sid, s in want_subs.items():
            if sid not in have_subs:
                guard()
                b.create_subscription(s)
                report.created.append(sid)
                pending.add(sid)
    except ngsild.BrokerError as e:
        report.errors.append(str(e))


def reconcile(swarm, context_url, former=None, guard=None, pending=None):
    """One pass: bring every broker of the swarm to the plan. Returns (plan, report).

    former   broker id -> URL of brokers that are no longer part of the swarm (a device that left or
             was evicted) and may still hold managed objects: they are brought to an empty plan.
    guard    called before every change; raises Fenced to stop the pass (see service.py).
    pending  a set of copy subscription ids whose target is still owed a backfill. Give the SAME set to
             every pass: an id is added when its subscription is created or revived and removed when
             its backfill went through, so one that could not be done is done by a later pass.
    """
    guard = guard or (lambda: None)
    pending = set() if pending is None else pending
    plan = desired_plan(swarm)
    report = Report()
    pending.intersection_update(plan.copies)    # a copy that is no longer wanted is owed nothing
    brokers = {**(former or {}), **swarm.brokers()}
    if not brokers:
        return plan, report
    with ThreadPoolExecutor(max_workers=len(brokers)) as pool:
        futures = [pool.submit(_apply_broker, name, url, context_url, plan.registrations.get(name, {}),
                               plan.subscriptions.get(name, {}), report, guard, pending) for name, url in brokers.items()]
        for f in futures:
            f.result()
    if pending:
        _backfill(swarm, plan, context_url, pending, report, guard)
    report.pending = sorted(pending)
    return plan, report


def _backfill(swarm, plan, context_url, pending, report, guard):
    """Bring the targets of new copies up to date: a subscription only delivers future changes.

    swarm copy  -> everything the Leader's DDM holds (it is authoritative for swarm records)
    device copy -> first the other holders' copies (the only place where the records of a
                   lost device survive), then the source NDS (authoritative, freshest - last wins)

    An id leaves `pending` only when its target answered and every read and write for it went
    through. The rest is tried again on the next pass. One thing is not waited for: another holder
    that does not answer has nothing to give now, and is not asked again later.
    """
    urls = swarm.brokers()

    def fetch(name, types):
        return ngsild.Broker(name, urls[name], context_url, timeout=(0.7, 3.0)).query(types, local=True)

    def push(target, entities):
        if not entities:
            return
        guard()
        ngsild.Broker(target, urls[target], context_url, timeout=(0.7, 5.0)).push_notification(entities)
        report.backfilled[target] = report.backfilled.get(target, 0) + len(entities)

    holders = [h.ddm_id for h in swarm.holders()]
    down = set(report.unreachable)   # did not answer earlier in this pass: no need to probe again
    alive = {}                       # target -> it answers. A member that is cut off must not hold up the others
    synced = {}                      # target -> the other holders' copies were pushed to it (once per pass)
    for sid in sorted(pending):
        kind, src, target = plan.copies[sid]
        if target not in alive:
            alive[target] = target not in down and ngsild.Broker(target, urls[target], context_url).alive()
            if not alive[target]:
                down.add(target)
                report.unreachable.append(target)
        if not alive[target]:
            continue
        try:
            if kind == "swarm":
                push(target, fetch(src, settings.SWARM_TYPES))
            else:
                if target not in synced:
                    synced[target] = True
                    for h in holders:
                        if h != target and h not in down:
                            try:
                                push(target, fetch(h, settings.DEVICE_TYPES))
                            except ngsild.BrokerError as e:
                                synced[target] = False
                                report.errors.append(f"backfill of {target} from {h}: {e}")
                push(target, fetch(src, settings.DEVICE_TYPES))
                if not synced[target]:
                    continue
            pending.discard(sid)
        except ngsild.BrokerError as e:
            report.errors.append(f"backfill {src} -> {target}: {e}")


def managed_objects(brokers, context_url, timeout=(0.5, 1.5)):
    """broker id -> (registrations, copy subscriptions) it holds under the managed prefixes, retired ones included.

    `brokers` is broker id -> URL. A broker that does not answer gets (None, None).
    """
    def one(item):
        name, url = item
        b = ngsild.Broker(name, url, context_url, timeout=timeout)
        try:
            return name, b.list_registrations(REG_PREFIX), b.list_subscriptions(SUB_PREFIX)
        except ngsild.BrokerError:
            return name, None, None
    if not brokers:
        return {}
    with ThreadPoolExecutor(max_workers=len(brokers)) as pool:
        return {n: (regs, subs) for n, regs, subs in pool.map(one, brokers.items())}
