"""The reconciler against brokers that exist only in memory: no Docker, no network.

    python -m unittest discover -s tests -v          (from the csr directory, with `requests` installed)

FakeBroker stands in for ngsild.Broker and keeps registrations, subscriptions and entities in
dicts. A broker can be switched off, which is how the failure cases are staged.
"""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from cognets_csr import federation, ngsild  # noqa: E402

WORLD = {}   # broker id -> {"up": bool, "regs": {}, "subs": {}, "entities": {}}


class FakeBroker:
    def __init__(self, name, url, context_url, timeout=None):
        self.name = name
        self.w = WORLD.setdefault(name, {"up": True, "regs": {}, "subs": {}, "entities": {}})

    def _up(self):
        if not self.w["up"]:
            raise ngsild.BrokerError(self.name, "unreachable")

    def alive(self, timeout=None):
        return self.w["up"]

    def list_registrations(self, prefix=""):
        self._up()
        return [dict(g) for g in self.w["regs"].values() if g["id"].startswith(prefix)]

    def list_subscriptions(self, prefix=""):
        self._up()
        return [dict(s) for s in self.w["subs"].values() if s["id"].startswith(prefix)]

    def create_registration(self, reg):
        self._up()
        self.w["regs"][reg["id"]] = dict(reg)

    def patch_registration(self, reg_id, body):
        self._up()
        self.w["regs"][reg_id].update(body)

    def delete_registration(self, reg_id):
        self._up()
        self.w["regs"].pop(reg_id, None)

    def create_subscription(self, sub):
        self._up()
        self.w["subs"][sub["id"]] = dict(sub, isActive=True)

    def patch_subscription(self, sub_id, body):
        self._up()
        self.w["subs"][sub_id].update(body)

    def delete_subscription(self, sub_id):
        self._up()
        self.w["subs"].pop(sub_id, None)

    def query(self, types, local=False, **_):
        self._up()
        return [dict(e) for e in self.w["entities"].values() if e["type"] in types]

    def push_notification(self, entities, subscription_id=None):
        self._up()
        for e in entities:
            self.w["entities"][e["id"]] = dict(e)


def swarm(n, leader="dev1", replica="dev2", era=1, observers=True):
    return federation.Swarm.from_json({
        "era": era, "leader": leader, "replica": replica,
        "members": [{"id": f"dev{i}", "nds": f"http://dev{i}-nds:1026", "ddm": f"http://dev{i}-ddm:1026"}
                    for i in range(1, n + 1)],
        "observers": [{"id": "laptop-broker", "url": "http://laptop-broker:1026"}] if observers else []})


def write(broker, etype, name):
    FakeBroker(broker, "", "").w["entities"][f"urn:ngsi-ld:{etype}:{name}"] = {"id": f"urn:ngsi-ld:{etype}:{name}", "type": etype}


def holds(broker, etype, name):
    return f"urn:ngsi-ld:{etype}:{name}" in WORLD[broker]["entities"]


def switch(broker, up):
    FakeBroker(broker, "", "").w["up"] = up


def in_service(broker):
    w = WORLD[broker]
    return len(federation.active(w["regs"].values())), len(federation.active(w["subs"].values()))


class Reconcile(unittest.TestCase):
    def setUp(self):
        WORLD.clear()
        self._broker, ngsild.Broker = ngsild.Broker, FakeBroker
        self._grace = federation.RETIRE_GRACE_S
        for i in (1, 2, 3):                      # what the blocks of a running swarm have written
            write(f"dev{i}-nds", "Device", f"dev{i}")
        write("dev1-ddm", "SwarmContext", "cognets")

    def tearDown(self):
        ngsild.Broker, federation.RETIRE_GRACE_S = self._broker, self._grace

    def run_pass(self, s, pending, **kw):
        plan, report = federation.reconcile(s, "http://context/x.jsonld", pending=pending, **kw)
        self.assertEqual(report.errors, [])
        return report

    def test_founding_creates_the_plan_and_backfills(self):
        pending = set()
        r = self.run_pass(swarm(3), pending)
        self.assertEqual((len(r.created), r.pending, pending), (20, [], set()))        # 12 registrations + 8 copies
        self.assertEqual(in_service("dev1-ddm"), (2, 2))                                 # mesh x2, swarm copy x2
        self.assertEqual(in_service("dev3-nds"), (1, 2))                                 # local, device copy x2
        self.assertEqual(in_service("laptop-broker"), (3, 0))
        for holder in ("dev1-ddm", "dev2-ddm"):
            self.assertTrue(all(holds(holder, "Device", f"dev{i}") for i in (1, 2, 3)), holder)
        self.assertFalse(holds("dev3-ddm", "Device", "dev1"))                           # not a holder: reads through the mesh
        self.assertTrue(holds("dev2-ddm", "SwarmContext", "cognets") and holds("dev3-ddm", "SwarmContext", "cognets"))
        again = self.run_pass(swarm(3), pending)
        self.assertFalse(again.changed())                                                # idempotent

    def test_a_target_that_is_down_is_backfilled_when_it_is_back(self):
        switch("dev3-ddm", False)
        pending = set()
        r = self.run_pass(swarm(3), pending)
        self.assertEqual(r.pending, ["urn:ngsi-ld:Subscription:cognets:copy:swarm:dev1-ddm:dev3-ddm"])
        self.assertIn("dev3-ddm", r.unreachable)
        self.assertFalse(holds("dev3-ddm", "SwarmContext", "cognets"))
        self.assertEqual(self.run_pass(swarm(3), pending).pending, r.pending)            # still down: still owed
        switch("dev3-ddm", True)
        r = self.run_pass(swarm(3), pending)
        self.assertEqual((r.pending, pending), ([], set()))
        self.assertTrue(holds("dev3-ddm", "SwarmContext", "cognets"))
        self.assertEqual(in_service("dev3-ddm"), (2, 0))                                 # its registrations came too

    def test_a_holder_that_is_down_does_not_hold_up_the_other(self):
        switch("dev2-ddm", False)                                                        # the Replica's DDM
        pending = set()
        r = self.run_pass(swarm(3), pending)                                             # run_pass: no errors
        self.assertTrue(all(holds("dev1-ddm", "Device", f"dev{i}") for i in (1, 2, 3)))
        self.assertEqual([p.rsplit(":", 1)[1] for p in r.pending], ["dev2-ddm"] * 4)     # 3 device copies + the swarm copy
        switch("dev2-ddm", True)
        self.assertEqual(self.run_pass(swarm(3), pending).pending, [])
        self.assertTrue(all(holds("dev2-ddm", "Device", f"dev{i}") for i in (1, 2, 3)) and holds("dev2-ddm", "SwarmContext", "cognets"))

    def test_a_failed_read_keeps_the_backfill_owed(self):
        real = FakeBroker.query
        FakeBroker.query = lambda self, types, local=False, **_: (_ for _ in ()).throw(ngsild.BrokerError(self.name, "HTTP 500"))
        try:
            pending = set()
            plan, r = federation.reconcile(swarm(3), "http://context/x.jsonld", pending=pending)
        finally:
            FakeBroker.query = real
        self.assertEqual((len(r.created), len(r.pending), len(r.errors) > 0), (20, 8, True))
        r = self.run_pass(swarm(3), pending)                                             # nothing is created in this pass...
        self.assertEqual((len(r.created), r.pending), (0, []))
        self.assertTrue(holds("dev2-ddm", "Device", "dev3"))                             # ...and the backfill is done all the same

    def test_a_pass_that_is_stopped_changes_nothing_more_and_loses_no_backfill(self):
        calls, one_at_a_time = [], threading.Lock()   # the brokers are handled in parallel

        def guard():
            with one_at_a_time:
                calls.append(1)
                if len(calls) > 15:
                    raise federation.Fenced()

        pending = set()
        with self.assertRaises(federation.Fenced):
            federation.reconcile(swarm(3), "http://context/x.jsonld", guard=guard, pending=pending)
        made = sum(len(w["regs"]) + len(w["subs"]) for w in WORLD.values())
        self.assertEqual(made, 15)                                                       # not one change after the stop
        self.assertFalse(holds("dev2-ddm", "Device", "dev3"))
        self.assertEqual(len(pending), sum(len(w["subs"]) for w in WORLD.values()))      # every copy made is still owed
        r = self.run_pass(swarm(3), pending)                                             # the next acting pass finishes it
        self.assertEqual((len(r.created), r.pending), (5, []))
        self.assertTrue(holds("dev2-ddm", "Device", "dev3"))

    def test_a_new_leader_repoints_the_copies(self):
        pending = set()
        self.run_pass(swarm(3), pending)
        write("dev2-ddm", "GameResult", "round7")
        r = self.run_pass(swarm(3, leader="dev2", replica="dev3", era=2), pending)
        self.assertEqual(in_service("dev1-ddm"), (2, 0))                                 # its swarm copies are switched off
        self.assertEqual(in_service("dev2-ddm"), (2, 2))
        self.assertEqual(len(WORLD["dev1-ddm"]["subs"]), 2)                              # switched off, not deleted yet
        self.assertEqual((len(r.retired), r.pending), (2 + 3, []))                       # 2 swarm copies, 3 device copies to dev1
        self.assertTrue(holds("dev3-ddm", "Device", "dev1") and holds("dev3-ddm", "GameResult", "round7"))

    def test_a_device_that_left_is_cleaned_in_two_phases_and_revived_if_it_returns(self):
        pending = set()
        self.run_pass(swarm(3), pending)
        former = {"dev3-nds": "http://dev3-nds:1026", "dev3-ddm": "http://dev3-ddm:1026"}
        r = self.run_pass(swarm(2), pending, former=former)
        self.assertEqual(in_service("dev3-nds"), (0, 0))
        self.assertEqual(len(WORLD["dev3-nds"]["regs"]) + len(WORLD["dev3-nds"]["subs"]), 3)   # phase 1: all still there
        self.assertEqual(len(r.deleted), 0)
        back = self.run_pass(swarm(3), pending)                                          # it returns within the grace time
        self.assertEqual((len(back.revived), len(back.created), back.pending), (9, 0, []))    # 5 on dev3, 4 that point at it
        self.assertEqual(in_service("dev3-nds"), (1, 2))
        self.run_pass(swarm(2), pending, former=former)                                  # it leaves for good
        federation.RETIRE_GRACE_S = 0
        time.sleep(0.01)
        r = self.run_pass(swarm(2), pending, former=former)                              # phase 2
        self.assertEqual(len(r.deleted), 9)
        self.assertEqual(WORLD["dev3-nds"]["regs"] | WORLD["dev3-nds"]["subs"] | WORLD["dev3-ddm"]["regs"], {})
        self.assertEqual(sorted(self.run_pass(swarm(2), pending, former=former).empty), ["dev3-ddm", "dev3-nds"])

    def test_plan_sizes(self):
        for n, want in ((2, (6, 5)), (3, (12, 8)), (4, (20, 11)), (5, (30, 14))):       # n + n(n-1) + n, (n-1) + 2n
            self.assertEqual(federation.desired_plan(swarm(n)).counts(), want, n)
        self.assertEqual(federation.desired_plan(swarm(2, observers=False)).counts(), (4, 5))


if __name__ == "__main__":
    unittest.main(verbosity=2)
