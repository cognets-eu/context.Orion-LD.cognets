"""Mock of the NON-broker blocks of one Full device.

One agent process per device stands in for blocks that are owned and built
elsewhere, so that the broker layer (NDS, DDM, CSR federation, copies) can be
exercised with realistic traffic and roles:

  NDR   writes the Device record, joins the swarm through the Leader      (mock)
  NDMo  writes DeviceKPI every KPI_PERIOD_S - also the device's life-sign  (mock)
  NGA   notified of each GameResult by its own DDM, writes its NodeBid     (mock)
  NWO   notified of Submodels by its own DDM, "runs" its share, writes
        WorkloadStatus                                                     (mock)
  Lock  a toy majority lease over HTTP between agents, standing in for the
        Paxos role lock between SGAs. It is NOT NGSI-LD, like the real one,
        and it has none of its safety guarantees.                          (mock)
On the device holding the lock (the Leader):
  SGA   plays a round every ROUND_PERIOD_S from the bids in its DDM        (mock)
  DSM   POST /model/execute -> writes Model + Submodels into its DDM       (mock)
  DRM   membership from the life-signs copied into its DDM; eviction       (mock)
The federation itself (registrations, copies, backfill) is NOT in here: it is the
Context Source Registry, a component of its own in the container devN-csr. All this
agent does for it is what the real lock/DRM block must do: tell the CSR of its own
device the swarm state, and for how long the device may act as Leader (csr_tick).

Rules every mock block follows - the contract real blocks must follow too:
  * write only to the brokers of its own device (never to a remote broker);
  * swarm records carry issuedBy = the writing device;
  * read with local=true on the hot path (copies are local), and subscribe to
    the local brokers to be told about changes.
"""

import collections
import hashlib
import json
import logging
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

from . import config as C
from . import federation, ngsild
from .ngsild import age_s, now_iso, prop, rel, val

log = logging.getLogger("agent")
BLOCK_SUB = "urn:ngsi-ld:Subscription:cognets:block:"


def mono():
    return time.monotonic()


def majority(n):
    return n // 2 + 1


def loop(name, period, fn):
    """Run fn forever every `period` seconds; never let an exception kill the thread."""
    def run():
        while True:
            try:
                fn()
            except Exception as e:  # noqa: BLE001
                log.warning("%s: %s", name, e)
            time.sleep(period)
    threading.Thread(target=run, name=name, daemon=True).start()


class Agent:
    def __init__(self, cfg, me):
        self.cfg, self.me, self.dev = cfg, me, cfg.device(me)
        self.nds = ngsild.Broker(f"{me}-nds", self.dev.nds, cfg.context_url)
        self.ddm = ngsild.Broker(f"{me}-ddm", self.dev.ddm, cfg.context_url)
        self.http = requests.Session()
        self.pool = ThreadPoolExecutor(max_workers=12)
        self.lk = threading.RLock()
        # what this device believes about the lock
        self.era, self.leader, self.replica, self.members = 0, None, None, []
        self.heard_leader_at = 0.0   # last renew/prepare accepted from the current leader
        self.lease_ok_at = 0.0       # (as leader) last time a majority acknowledged
        self.leader_since = 0.0
        # Leader duties
        self.membership = {}         # dev -> {"status", "joinedAt", "kpiAgeS"}
        self.joined_mono = {}        # dev -> monotonic time of its (re)join, for the eviction grace
        self.reconcile_now = threading.Event()   # the swarm state changed: tell the CSR now, and ask it for a pass
        self.last_reconcile = None                # the CSR's last pass, as its answers report it
        self.csr_seen = None                      # the CSR's own events already shown in this agent's event list
        self.csr_http = requests.Session()
        self.csr = {"reachable": None}            # this device's CSR as last seen
        self.round = 0
        # Participant view
        self.last_result_round, self.last_share, self.last_latency_ms = 0, None, None
        self.last_result_key = (0, 0)  # (era, round) of the last GameResult this device acted on
        self.kpi = {"cpu": random.uniform(.1, .5), "ram": random.uniform(.2, .6), "battery": random.uniform(.6, 1.)}
        self.running = set()
        self.events = collections.deque(maxlen=40)
        self.released = 0            # era whose leader resigned: stand for election without waiting for the lease
        self.left = False            # this device left the swarm on purpose (NDR leave, mock)

    # ------------------------------------------------------------------ helpers

    def event(self, msg, *args):
        text = msg % args if args else msg
        self.events.append(f"{now_iso()[11:19]} {text}")
        log.info(text)

    def send(self, dev_id, path, body, timeout=(0.4, 0.6)):
        try:
            r = self.http.post(self.cfg.device(dev_id).agent + path, json=body, timeout=timeout)
            return r.json() if r.headers.get("content-type", "").startswith("application/json") else None
        except (requests.RequestException, ValueError):
            return None

    def acting_leader(self):
        with self.lk:
            return self.leader == self.me and self.era > 0 and mono() - self.lease_ok_at <= C.LEASE_TIMEOUT_S

    def role(self):
        with self.lk:
            if self.left:
                return "left"
            if self.era == 0:
                return "unfounded"
            if self.leader == self.me:
                return "leader" if self.acting_leader() else "leader?"
            if self.me not in self.members:
                return "joining"
            return "replica" if self.replica == self.me else "participant"

    def view(self):
        with self.lk:
            return {"era": self.era, "leader": self.leader, "replica": self.replica, "members": list(self.members)}

    def adopt(self, v):
        if v.get("leader") == self.me and self.released and v["era"] <= self.released:
            v = dict(v, leader=None)  # this device resigned that era: it waits for the election, never re-takes it
        if v.get("leader") and v.get("replica") == v.get("leader"):
            log.warning("view with replica == leader adopted: %s", v)
        with self.lk:
            changed = (v["era"], v.get("leader"), v.get("replica")) != (self.era, self.leader, self.replica)
            was_leader = self.leader == self.me
            self.era, self.leader = v["era"], v.get("leader")
            self.replica, self.members = v.get("replica"), list(v.get("members") or self.members)
            if was_leader and self.leader != self.me:
                self.event("stepped down: era %s belongs to %s", self.era, self.leader)
        if changed:
            self.write_lock_state()

    # ------------------------------------------------------------------ records of this device (NDS)

    def write_device(self):
        self.nds.upsert([{
            "id": f"urn:ngsi-ld:Device:{self.me}", "type": "Device",
            "did": prop(f"did:key:mock-{self.me}"),
            "brokers": prop({"nds": self.dev.nds, "ddm": self.dev.ddm}),
            "status": prop("on"), "writtenAt": prop(now_iso())}])

    def ndmo_tick(self):
        k = self.kpi
        for key, lo, hi in (("cpu", .02, .98), ("ram", .05, .95), ("battery", .2, 1.)):
            k[key] = round(min(hi, max(lo, k[key] + random.uniform(-.05, .05))), 3)
        t = now_iso()
        self.nds.upsert([{"id": f"urn:ngsi-ld:DeviceKPI:{self.me}", "type": "DeviceKPI",
                          "cpu": prop(k["cpu"], t), "ram": prop(k["ram"], t), "battery": prop(k["battery"], t),
                          "device": rel(f"urn:ngsi-ld:Device:{self.me}")}])

    def write_lock_state(self):
        v = self.view()
        try:
            self.nds.upsert([{"id": f"urn:ngsi-ld:LockState:{self.me}", "type": "LockState",
                              "era": prop(v["era"]), "leader": prop(v["leader"] or ""),
                              "replica": prop(v["replica"] or ""), "members": prop(v["members"]),
                              "role": prop(self.role()), "writtenAt": prop(now_iso())}])
        except ngsild.BrokerError as e:
            log.warning("LockState: %s", e)

    def recover_lock_state(self):
        """After a restart: take the last lock view from this device's own NDS (a LOCAL record).

        The view is only a starting point. A former leader acts again only once a majority
        acknowledges its renewals; otherwise the Replica takes over after the lease timeout.
        """
        ls = self.nds.get_entity(f"urn:ngsi-ld:LockState:{self.me}", local=True)
        era = int(val(ls, "era", 0) or 0)
        if era == 0:
            return
        members = list(val(ls, "members", []) or [])
        if val(ls, "leader") == self.me:
            # As the (former) leader, the swarm records in its own DDM are the authority on membership.
            try:
                recs = self.ddm.query(["SwarmMembership"], local=True)
                active = [e["id"].rsplit(":", 1)[1] for e in recs if val(e, "status") != "left"]
                members = sorted(set(active) | {self.me}) if active else members
            except ngsild.BrokerError:
                pass
        with self.lk:
            self.era, self.leader = era, val(ls, "leader") or None
            self.replica, self.members = val(ls, "replica") or None, members
            self.heard_leader_at = self.leader_since = mono()
            if self.leader == self.me:
                self.membership = {m: {"status": "active", "joinedAt": now_iso(), "kpiAgeS": None} for m in members}
        self.event("recovered lock view from own NDS: era %s, leader %s, replica %s, members %s",
                   era, self.leader, self.replica, members)

    def ensure_block_subscriptions(self):
        """Blocks subscribe at the brokers of their own device (M6: the DDM notifies the NWO/NGA)."""
        for name, etype, path in (("nga", "GameResult", "/notify/gameresult"), ("nwo", "Submodel", "/notify/submodel")):
            sid = f"{BLOCK_SUB}{self.me}:{name}"
            if self.ddm.get_subscription(sid) is None:
                self.ddm.create_subscription({
                    "id": sid, "type": "Subscription", "description": f"{name.upper()} of {self.me}",
                    "entities": [{"type": etype}],
                    "notification": {"endpoint": {"uri": self.dev.agent + path, "accept": "application/json"}}})
                self.event("subscribed %s to %s at own DDM", name.upper(), etype)

    # ------------------------------------------------------------------ swarm records (Leader's DDM)

    def swarm_entity(self, eid, etype, **attrs):
        e = {"id": eid, "type": etype, "issuedBy": prop(self.me), "issuedAt": prop(now_iso())}
        for k, v in attrs.items():
            e[k] = rel(v[1]) if isinstance(v, tuple) and v[0] == "rel" else prop(v)
        return e

    def publish_swarm_state(self, devices=None):
        v = self.view()
        ents = [self.swarm_entity(C.SWARM_CONTEXT_ID, "SwarmContext", era=v["era"], leader=v["leader"],
                                  replica=v["replica"] or "", members=v["members"])]
        with self.lk:
            for d in devices or list(self.membership):
                m = self.membership.get(d)
                if m:
                    ents.append(self.swarm_entity(f"urn:ngsi-ld:SwarmMembership:{d}", "SwarmMembership",
                                                  device=("rel", f"urn:ngsi-ld:Device:{d}"), status=m["status"],
                                                  joinedAt=m["joinedAt"], era=v["era"]))
        self.ddm.upsert(ents)
        self.write_lock_state()  # keep the local LockState in step with the membership (restart recovery)

    # ------------------------------------------------------------------ mock lock

    def try_become_leader(self, new_era, reason, replica_hint=None):
        with self.lk:
            members = list(self.members)
        if reason == "found":
            peers = [d.id for d in self.cfg.devices if d.id != self.me]
        else:
            peers = [m for m in members if m != self.me]
        msg = {"era": new_era, "candidate": self.me, "reason": reason, "members": members, "sentAt": time.time()}
        answers = list(self.pool.map(lambda p: (p, self.send(p, "/lock/prepare", msg)), peers))
        ackers = sorted(p for p, a in answers if a and a.get("ack"))
        if reason == "found":
            members = [self.me] + ackers
        elif self.me not in members:
            members = [self.me] + members
        if reason != "found" and 1 + len(ackers) < majority(len(members)):
            log.info("prepare era %s (%s): %d/%d acks - not enough", new_era, reason, 1 + len(ackers), len(members))
            # Learn the current view from the refusals (e.g. after being frozen: someone else
            # leads, and this device may have been evicted meanwhile -> join_tick rejoins it).
            views = [a for _, a in answers if a and not a.get("ack") and a.get("leader") and a.get("era", 0) >= self.era]
            if views:
                best = max(views, key=lambda a: a["era"])
                with self.lk:
                    self.heard_leader_at = mono()
                self.adopt(best)
            return False
        replica = replica_hint if replica_hint in ackers else (ackers[0] if ackers else None)
        known = {}  # joinedAt of the members, from the swarm records this DDM already holds as copies
        try:
            for e in self.ddm.query(["SwarmMembership"], local=True):
                known[e["id"].rsplit(":", 1)[1]] = val(e, "joinedAt")
        except ngsild.BrokerError:
            pass
        old = self.view()
        with self.lk:
            self.era, self.leader, self.replica, self.members = new_era, self.me, replica, members
            self.lease_ok_at = self.leader_since = mono()
            self.round = 0
            self.membership = {m: {"status": "active", "joinedAt": known.get(m) or now_iso(), "kpiAgeS": None}
                               for m in members}
        self.event("became LEADER of era %s (%s), replica %s, members %s", new_era, reason, replica, members)
        if reason == "takeover":
            self.event("took over from %s", old["leader"])
        self.publish_swarm_state()
        self.write_lock_state()
        self.renew_once()
        self.reconcile_now.set()
        return True

    def renew_once(self):
        v = self.view()
        peers = [m for m in v["members"] if m != self.me]
        msg = dict(v, leader=self.me, sentAt=time.time())
        answers = list(self.pool.map(lambda p: (p, self.send(p, "/lock/renew", msg)), peers))
        higher = [a for _, a in answers if a and a.get("era", 0) > v["era"]]
        acks = 1 + sum(1 for _, a in answers if a and a.get("ack"))
        if higher:
            self.adopt(max(higher, key=lambda a: a["era"]))
        elif acks >= majority(len(v["members"])):
            with self.lk:
                self.lease_ok_at = mono()

    def lock_tick(self):
        with self.lk:
            is_leader, era, leader, replica = self.leader == self.me, self.era, self.leader, self.replica
            members, heard = list(self.members), mono() - self.heard_leader_at
            released = self.released == era
        if era == 0 or self.left:
            return
        if is_leader:
            self.renew_once()
            with self.lk:
                if self.leader == self.me and mono() - self.lease_ok_at > C.LEASE_TIMEOUT_S:
                    self.event("lost the majority for %.0fs - not acting as leader", C.LEASE_TIMEOUT_S)
                    self.leader = None
            self.keep_replica()
            return
        if leader and self.me in members:
            # Who stands first: the Replica after one lease timeout, the others later and one at a time.
            rank = sorted(members, key=C.device_number).index(self.me)
            limit = C.LEASE_TIMEOUT_S if replica == self.me else 2 * C.LEASE_TIMEOUT_S + rank
            if heard > limit:
                if released:
                    self.event("leader %s resigned - standing for election", leader)
                    self.try_become_leader(era + 1, "election")
                else:
                    self.event("no renew from leader %s for %.1fs - trying to take over", leader, heard)
                    self.try_become_leader(era + 1, "takeover")

    def keep_replica(self):
        """DRM on the Leader: there is a Replica as long as there is another active member."""
        if not self.acting_leader():
            return
        with self.lk:
            old = self.replica
            if old and old != self.me and old in self.members:
                return
            candidates = sorted((m for m in self.members if m != self.me
                                 and self.membership.get(m, {}).get("status", "active") == "active"), key=C.device_number)
            self.replica = candidates[0] if candidates else None
            new = self.replica
        if new != old:
            self.event("DRM: %s is the new Replica%s", new, f" (was {old})" if old else "")
            self.publish_swarm_state([])
            self.reconcile_now.set()

    def join_tick(self):
        """NDR: check membership with the Leader; if this device is not a member, ask its DRM to (re)admit it."""
        with self.lk:
            leader, era, known = self.leader, self.era, list(self.members)
        if leader == self.me or self.left:
            return
        views = []
        if leader:  # the Leader is the authority on membership
            v = self.send(leader, "/lock/view", {})
            if v and v.get("leader") == leader and v.get("era", 0) >= era:
                views = [v]
        if not views:  # otherwise ask the devices it knows (address book + last known members) who the Leader is
            peers = [d for d in self.cfg.device_ids(known) if d != self.me]
            views = list(self.pool.map(lambda d: self.send(d, "/lock/view", {}), peers))
            views = [v for v in views if v and v.get("era", 0) > 0 and v.get("leader")]
        if not views:
            return
        best = max(views, key=lambda v: v["era"])
        if self.me in best.get("members", []):
            if (best["era"], best["leader"]) != (era, leader) or self.me not in self.members:
                self.adopt(best)
            return
        ans = self.send(best["leader"], "/join", {"device": self.me})
        if ans and ans.get("ok"):
            with self.lk:
                self.heard_leader_at = mono()
            self.adopt(ans)
            self.event("joined the swarm of era %s through leader %s", ans["era"], ans["leader"])

    # ------------------------------------------------------------------ Leader duties

    def drm_tick(self):
        """Membership from the life-signs (DeviceKPI) copied into this DDM; evict silent members."""
        if not self.acting_leader():
            return
        ages = {}
        for e in self.ddm.query(["DeviceKPI"], local=True):
            obs = (e.get("cpu") or {}).get("observedAt")
            ages[e["id"].rsplit(":", 1)[1]] = age_s(obs) if obs else None
        changed, left = [], []
        with self.lk:
            in_grace = mono() - self.leader_since < C.EVICT_AFTER_S + 3
            for d in list(self.members):
                if d == self.me:
                    continue
                age = ages.get(d)
                status = ("active" if age is not None and age <= C.STALE_AFTER_S else
                          "stale" if age is not None and age <= C.EVICT_AFTER_S else "left")
                joined_recently = mono() - self.joined_mono.get(d, -1e9) < C.EVICT_AFTER_S + 2
                if status == "left" and (in_grace or joined_recently):
                    status = "stale"
                m = self.membership.setdefault(d, {"status": "active", "joinedAt": now_iso(), "kpiAgeS": None})
                m["kpiAgeS"] = None if age is None else round(age, 1)
                if status != m["status"]:
                    changed.append((d, status))
            lefts = sorted(d for d, s in changed if s == "left")
            if len(lefts) > len(self.members) // 2:
                if lefts != getattr(self, "_guarded", None):
                    self.event("mass-expiry guard: %s look gone at once - not evicting", lefts)
                self._guarded = lefts
                changed = [(d, s) for d, s in changed if s != "left"]
            else:
                self._guarded = None
            for d, status in changed:
                self.membership[d]["status"] = status
                if status == "left":
                    self.members.remove(d)
                    left.append(d)
                    if self.replica == d:
                        candidates = sorted((m for m in self.members if m != self.me
                                             and self.membership.get(m, {}).get("status") == "active"), key=C.device_number)
                        self.replica = candidates[0] if candidates else None
        for d, status in changed:
            if status == "left":
                self.event("evicted %s (no life-sign for > %.0fs)", d, C.EVICT_AFTER_S)
            else:
                log.info("member %s is %s", d, status)
        if changed:
            self.publish_swarm_state([d for d, _ in changed])
        if left:
            self.write_lock_state()
            self.reconcile_now.set()

    def sga_tick(self):
        """One game round: shares from the bids copied into this DDM (P3), result into this DDM (8)."""
        if not self.acting_leader():
            return
        if self.round == 0:
            gr = self.ddm.get_entity(C.GAME_RESULT_ID, local=True)
            self.round = int(val(gr, "round", 0) or 0)
        bids = {}
        for e in self.ddm.query(["NodeBid"], local=True):
            bids[e["id"].rsplit(":", 1)[1]] = float(val(e, "bid", 1.0) or 1.0)
        with self.lk:
            active = sorted(m for m in self.members if m == self.me or self.membership.get(m, {}).get("status") == "active")
            era = self.era
        weights = {d: max(bids.get(d, 1.0), 0.01) for d in active}
        total = sum(weights.values())
        self.round += 1
        shares = {d: round(w / total, 3) for d, w in weights.items()}
        self.ddm.upsert([self.swarm_entity(C.GAME_RESULT_ID, "GameResult", round=self.round, era=era,
                                           shares=shares, participants=active)])

    def csr_tick(self):
        """Lock/DRM -> CSR: tell this device's Context Source Registry the swarm state.

        This is the whole integration with the CSR component: PUT the state whenever it changes and at
        least once per lease, with `leaseS` = for how long this device may still act as Leader (0 when it
        does not hold the lock). The CSR reconciles on its own while the lease runs, and stops when it lapses.
        """
        kicked = self.reconcile_now.wait(C.CSR_PUSH_PERIOD_S)
        self.reconcile_now.clear()
        v = self.view()
        with self.lk:
            holds = self.leader == self.me and self.era > 0
            lease = max(0.0, C.LEASE_TIMEOUT_S - (mono() - self.lease_ok_at)) if holds else 0.0
        body = federation.swarm_state(self.cfg, v["members"], v["leader"], v["replica"], era=v["era"], lease_s=round(lease, 2))
        try:
            r = self.csr_http.put(self.dev.csr + "/csr/v1/swarm", json=body, timeout=(0.5, 2))
            st = r.json()
            if r.status_code != 200:
                raise ValueError(f"HTTP {r.status_code}: {st.get('error')}")
            if kicked and st.get("active"):
                self.csr_http.post(self.dev.csr + "/csr/v1/reconcile", timeout=(0.5, 2))
        except (requests.RequestException, ValueError) as e:
            if self.csr.get("reachable") is not False:
                self.event("CSR of this device does not take the swarm state: %s", str(e)[:120])
            self.csr = {"reachable": False}
            return
        if self.csr.get("reachable") is False:
            self.event("CSR of this device answers again")
        self.csr = {"reachable": True, "active": st.get("active"), "applied": st.get("applied"),
                    "leaseRemainingS": st.get("leaseRemainingS")}
        # Show what the CSR did in this agent's event list. Its own events are the source: lastReconcile is
        # only the latest pass, and a pass that did something is often followed by a quiet one within the second.
        events = st.get("events") or []
        if self.csr_seen is not None:
            for line in events:
                text = line.partition(" ")[2]
                if line not in self.csr_seen and text.startswith(("federation:", "pass stopped:")):
                    self.event("%s", text)
        self.csr_seen = set(events)
        self.last_reconcile = st.get("lastReconcile")

    def execute_model(self, service, n):
        """DSM (M1-M5): plan the service from the latest game result and write it into this DDM."""
        gr = self.ddm.get_entity(C.GAME_RESULT_ID, local=True)
        shares = val(gr, "shares", {}) or {}
        with self.lk:
            active = [m for m in self.members if m == self.me or self.membership.get(m, {}).get("status") == "active"]
        ranked = sorted(active, key=lambda d: -float(shares.get(d, 0)))
        model_id = f"urn:ngsi-ld:Model:{service}"
        subs, assignments = [], {}
        for k in range(n):
            sid = f"urn:ngsi-ld:Submodel:{service}:{k}"
            node = ranked[k % len(ranked)]
            assignments[sid] = node
            subs.append(self.swarm_entity(sid, "Submodel", service=service, index=k, bestNodeId=node,
                                          containerImage="registry.local/cognets/mock-submodel:1",
                                          model=("rel", model_id)))
        model = self.swarm_entity(model_id, "Model", service=service, submodels=list(assignments),
                                  status="planned", requestedAt=now_iso(), era=self.era)
        self.ddm.upsert([model] + subs)
        self.event("DSM: planned %s with %d submodels %s", service, n, assignments)
        return {"model": model_id, "assignments": assignments}

    # ------------------------------------------------------------------ notifications from own DDM

    def on_game_result(self, entities):
        for e in entities:
            r, era = int(val(e, "round", 0) or 0), int(val(e, "era", 0) or 0)
            if (era, r) <= self.last_result_key:
                continue
            issued = val(e, "issuedAt")
            self.last_result_key = (era, r)
            self.last_result_round = r
            self.last_share = (val(e, "shares", {}) or {}).get(self.me)
            self.last_latency_ms = None if not issued else int(age_s(issued) * 1000)
            bid = round((1 - self.kpi["cpu"]) * self.kpi["battery"] + random.uniform(0, .1), 3)
            self.pool.submit(self.nds.upsert, [{
                "id": f"urn:ngsi-ld:NodeBid:{self.me}", "type": "NodeBid", "round": prop(r), "bid": prop(bid),
                "share": prop(self.last_share), "latencyMs": prop(self.last_latency_ms),
                "device": rel(f"urn:ngsi-ld:Device:{self.me}")}])

    def on_submodel(self, entities):
        for e in entities:
            if val(e, "bestNodeId") == self.me and (e["id"], val(e, "issuedAt")) not in self.running:
                self.running.add((e["id"], val(e, "issuedAt")))
                self.pool.submit(self.run_submodel, e)

    def run_submodel(self, e):
        time.sleep(random.uniform(1.0, 2.0))  # M7-M9: NCE launches the AI-Submodel, which runs (mocked)
        service, idx = val(e, "service"), val(e, "index")
        result = f"{service}/{idx}: processed on {self.me}"
        self.nds.upsert([{  # M10 output into the NDS; M11 signing mocked as a hash; M12/M13 = copies
            "id": f"urn:ngsi-ld:WorkloadStatus:{service}:{idx}", "type": "WorkloadStatus",
            "service": prop(service), "submodel": rel(e["id"]), "device": rel(f"urn:ngsi-ld:Device:{self.me}"),
            "status": prop("done"), "result": prop(result),
            "integrityHash": prop(hashlib.sha256(result.encode()).hexdigest()), "finishedAt": prop(now_iso())}])
        self.event("NWO: finished %s", e["id"])

    # ------------------------------------------------------------------ leaving and resigning (mock)

    def leave(self):
        """NDR (mock): leave the swarm on purpose, e.g. before the device is decommissioned.

        A Leader hands the lock over first (to the Replica if there is one), then every leaver asks the
        Leader's DRM to drop it: the reconciler retires its paths at once instead of after an eviction.
        """
        v = self.view()
        if v["era"] == 0 or self.me not in v["members"]:
            self.left = True
            return {"ok": True, "note": "not a member", **v}
        others = [m for m in v["members"] if m != self.me]
        leader = v["leader"]
        if self.acting_leader():
            if not others:
                self.left = True
                self.event("left: last member, the swarm of era %s ends", v["era"])
                return {"ok": True, "note": "last member", **v}
            target = v["replica"] if v["replica"] in others else sorted(others, key=C.device_number)[0]
            successor = next((m for m in sorted(others, key=C.device_number) if m != target), None)
            ans = self.send(target, "/lock/become", {"era": v["era"] + 1, "replica": successor, "sentAt": time.time()},
                            timeout=(0.5, 5))
            if not (ans and ans.get("ok")):
                return {"ok": False, "error": f"hand-over to {target} before leaving failed", **v}
            self.adopt(ans)
            leader = target
        ans = self.send(leader, "/drm/leave", {"device": self.me}, timeout=(0.5, 3))
        if not (ans and ans.get("ok")):
            return {"ok": False, "error": f"the DRM of leader {leader} did not answer", **v}
        with self.lk:
            self.left = True
            self.members = [m for m in ans.get("members", []) if m != self.me]
            self.leader, self.replica, self.era = ans.get("leader"), ans.get("replica"), ans.get("era", self.era)
        self.event("left the swarm of era %s (leader %s)", ans.get("era"), leader)
        self.write_lock_state()
        return {"ok": True, **ans}

    def drop_member(self, d):
        """DRM on the Leader: a member leaves on purpose - drop it now, no eviction delay."""
        with self.lk:
            if d in self.members:
                self.members.remove(d)
            m = self.membership.setdefault(d, {"status": "active", "joinedAt": now_iso(), "kpiAgeS": None})
            m["status"] = "left"
            if self.replica == d:
                candidates = sorted((x for x in self.members if x != self.me
                                     and self.membership.get(x, {}).get("status") == "active"), key=C.device_number)
                self.replica = candidates[0] if candidates else None
        self.event("DRM: %s left the swarm", d)
        self.publish_swarm_state([d])
        self.write_lock_state()
        self.reconcile_now.set()

    def resign(self):
        """Give up the lock without naming a successor: the members hold an election at once.

        Mock rule: the Replica stands first; if it does not win, the other members stand one at a time.
        """
        with self.lk:
            v = self.view()
            self.leader = None          # stop acting now; era and members stay
            self.released = v["era"]
            others = sorted((m for m in v["members"] if m != self.me), key=C.device_number)
            first = v["replica"] if v["replica"] in others else (others[0] if others else None)
        self.event("resigned the lock of era %s - the members elect a new leader (%s stands first)", v["era"], first)
        msg = {"era": v["era"], "leader": self.me, "first": first, "sentAt": time.time()}
        peers = [m for m in v["members"] if m != self.me]
        acks = [a for a in self.pool.map(lambda p: self.send(p, "/lock/release", msg), peers) if a and a.get("ack")]
        self.write_lock_state()
        return {"ok": True, "era": v["era"], "released": len(acks), "replica": v["replica"]}

    # ------------------------------------------------------------------ HTTP API

    def handle(self, method, path, body):
        if method == "GET" and path == "/state":
            with self.lk:
                return 200, {"device": self.me, "role": self.role(), **self.view(),
                             "heardLeaderAgoS": None if self.heard_leader_at == 0 else round(mono() - self.heard_leader_at, 1),
                             "round": self.round if self.leader == self.me else self.last_result_round,
                             "lastShare": self.last_share, "lastResultLatencyMs": self.last_latency_ms,
                             "membership": self.membership if self.leader == self.me else None,
                             "lastReconcile": self.last_reconcile if self.leader == self.me else None,
                             "csr": self.csr,
                             "events": list(self.events)[-12:]}
        if path == "/lock/view":
            return 200, ({"era": 0, "leader": None, "replica": None, "members": [], "left": True} if self.left else self.view())
        if path == "/leave":
            out = self.leave()
            return (200 if out.get("ok") else 409), out
        if path == "/drm/leave":
            if not self.acting_leader():
                return 409, {"ok": False, "error": "not the leader", **self.view()}
            self.drop_member(body["device"])
            return 200, {"ok": True, **self.view(), "leader": self.me}
        if self.left and path.startswith("/lock/"):
            return 200, {"ack": False, "left": True, **self.view()}
        if path.startswith("/lock/") and time.time() - body.get("sentAt", time.time()) > C.LEASE_TIMEOUT_S:
            # e.g. delivered late because this device was frozen: never act on an old lock message
            return 200, {"ack": False, "stale": True, **self.view()}
        if path == "/lock/resign":
            if not self.acting_leader():
                return 409, {"ok": False, "error": "not the acting leader", **self.view()}
            return 200, self.resign()
        if path == "/lock/release":
            with self.lk:
                ok = body["era"] == self.era and body["leader"] == self.leader
                if ok:  # as if the lease had just run out: the Replica stands at once, the others later
                    self.released = body["era"]
                    self.replica = body.get("first") or self.replica
                    self.heard_leader_at = mono() - C.LEASE_TIMEOUT_S - 0.01
            return 200, {"ack": ok}
        if path == "/lock/renew":
            with self.lk:
                if body["era"] > self.era or (body["era"] == self.era and body["leader"] == self.leader):
                    self.heard_leader_at = mono()
                    ok = True
                else:
                    ok = False
            if ok:
                self.adopt(body)
                return 200, {"ack": True, "era": body["era"]}
            return 200, {"ack": False, **self.view()}
        if path == "/lock/prepare":
            with self.lk:
                silent = mono() - self.heard_leader_at
                ok = body["era"] > self.era and (
                    body["reason"] in ("found", "handover") or self.leader is None or silent > 0.75 * C.LEASE_TIMEOUT_S)
                if body["reason"] == "found" and self.era != 0:
                    ok = False
                if body["reason"] in ("takeover", "election") and self.acting_leader():
                    ok = False  # a leader that still has its majority does not give way
                if ok:
                    if self.leader == self.me:
                        self.event("stepped down: %s prepares era %s (%s)", body["candidate"], body["era"], body["reason"])
                    self.era, self.leader, self.heard_leader_at = body["era"], body["candidate"], mono()
                    if body.get("members"):
                        self.members = list(body["members"])
            return 200, {"ack": ok, **self.view()}
        if path == "/lock/found":
            if self.era != 0:
                return 409, {"error": f"already founded (era {self.era}, leader {self.leader})"}
            ok = self.try_become_leader(1, "found", body.get("replica"))
            return (200 if ok else 500), self.view()
        if path == "/lock/handover":
            if not self.acting_leader():
                return 409, {"error": "not the acting leader", **self.view()}
            target = body["leader"]
            ans = self.send(target, "/lock/become", {"era": self.era + 1, "replica": self.me}, timeout=(0.5, 5))
            return 200, {"handover": ans}
        if path == "/lock/become":
            ok = self.try_become_leader(body["era"], "handover", body.get("replica"))
            return 200, {"ok": ok, **self.view()}
        if path == "/join":
            if not self.acting_leader():
                return 409, {"ok": False, "error": "not the leader", **self.view()}
            d = body["device"]
            with self.lk:
                new = d not in self.members
                if new:
                    self.members.append(d)
                self.membership[d] = {"status": "active", "joinedAt": now_iso(), "kpiAgeS": None}
                self.joined_mono[d] = mono()
                if self.replica is None and d != self.me:
                    self.replica = d
            self.event("DRM: %s %s", d, "admitted" if new else "re-admitted")
            self.publish_swarm_state([d])
            self.reconcile_now.set()
            return 200, {"ok": True, **self.view(), "leader": self.me}
        if path == "/model/execute":
            if not self.acting_leader():
                return 409, {"error": "not the leader", **self.view()}
            return 200, self.execute_model(body["service"], int(body.get("submodels", 3)))
        if path == "/reconcile":
            self.reconcile_now.set()
            return 200, {"ok": self.acting_leader()}
        if path == "/notify/gameresult":
            self.on_game_result(body.get("data", []))
            return 204, None
        if path == "/notify/submodel":
            self.on_submodel(body.get("data", []))
            return 204, None
        return 404, {"error": f"no route {method} {path}"}


def serve(agent, port=8080):
    class Handler(BaseHTTPRequestHandler):
        def _do(self, method):
            length = int(self.headers.get("content-length") or 0)
            try:
                body = json.loads(self.rfile.read(length)) if length else {}
                status, out = agent.handle(method, self.path.split("?")[0], body)
            except Exception as e:  # noqa: BLE001
                log.exception("request %s %s", method, self.path)
                status, out = 500, {"error": str(e)}
            data = b"" if out is None else json.dumps(out).encode()
            self.send_response(status)
            if out is not None:
                self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._do("GET")

        def do_POST(self):
            self._do("POST")

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request, client_address):
            pass  # the caller gave up (timeouts, a frozen device answering late): nothing to report

    server = Server(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()


def main():
    me = os.environ["DEVICE_ID"]
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s {me} %(threadName)-9s %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("urllib3").setLevel(logging.ERROR)
    agent = Agent(C.Config(), me)
    serve(agent)
    while True:  # NDR: the device's first record, once its broker is up
        try:
            agent.write_device()
            agent.recover_lock_state()
            agent.write_lock_state()
            break
        except ngsild.BrokerError as e:
            log.info("waiting for own NDS: %s", e)
            time.sleep(1)
    agent.event("NDR: Device record written to own NDS")
    loop("blocksubs", 10, agent.ensure_block_subscriptions)
    loop("ndmo", C.KPI_PERIOD_S, agent.ndmo_tick)
    loop("lock", 1.0, agent.lock_tick)
    loop("join", 2.0, agent.join_tick)
    loop("drm", 1.0, agent.drm_tick)
    loop("sga", C.ROUND_PERIOD_S, agent.sga_tick)
    loop("csr", 0.0, agent.csr_tick)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
