"""The service over HTTP: API, validation and Leader fencing. No brokers needed: every broker
address in the swarm state points at a closed port, so the passes find them all unreachable.

    python -m unittest discover -s tests -v          (from the csr directory, with `requests` installed)
"""

import json
import os
import subprocess
import sys
import time
import unittest
import urllib.error
import urllib.request

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
PORT = 18220


def call(method, path, body=None):
    req = urllib.request.Request(f"http://127.0.0.1:{PORT}{path}", method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def state(n, leader="dev1", replica="dev2", era=1, lease=0):
    return {"era": era, "leader": leader, "replica": replica, "leaseS": lease,
            "members": [{"id": f"dev{i}", "nds": f"http://127.0.0.1:1/{i}n", "ddm": f"http://127.0.0.1:1/{i}d"}
                        for i in range(1, n + 1)],
            "observers": [{"id": "laptop-broker", "url": "http://127.0.0.1:1/l"}]}


def wait_for(cond, seconds=3.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        st = call("GET", "/csr/v1/status")[1]
        if cond(st):
            return st
        time.sleep(0.05)
    return st


class Service(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        env = dict(os.environ, CSR_DEVICE_ID="dev1", CSR_CONTEXT_URL="http://context/x.jsonld", CSR_PORT=str(PORT),
                   PYTHONPATH=ROOT, PYTHONDONTWRITEBYTECODE="1")
        cls.proc = subprocess.Popen([sys.executable, "-m", "cognets_csr"], env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try:
                if call("GET", "/csr/v1/health")[0] == 200:
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("the service did not start")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)

    def setUp(self):
        call("PUT", "/csr/v1/swarm", {"era": 0, "members": []})        # every test starts from an unfounded swarm

    def test_passive_until_its_device_leads_with_a_lease(self):
        c, st = call("GET", "/csr/v1/status")
        self.assertEqual((c, st["active"], st["applied"], st["era"]), (200, False, False, 0))
        c, st = call("PUT", "/csr/v1/swarm", state(3))
        self.assertEqual((c, st["active"]), (200, False), "a state without a lease")
        self.assertEqual(call("POST", "/csr/v1/reconcile")[0], 409)
        c, st = call("PUT", "/csr/v1/swarm", state(3, leader="dev2", replica="dev1", lease=5))
        self.assertFalse(st["active"], "a lease for another device's leadership")
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=5))
        self.assertTrue(st["active"] and 0 < st["leaseRemainingS"] <= 5)
        self.assertEqual(call("POST", "/csr/v1/reconcile")[0], 202)
        self.assertEqual(call("GET", "/csr/v1/health")[1], {"status": "ok", "device": "dev1", "active": True})

    def test_the_lease_runs_out_by_itself_and_is_capped(self):
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=0.6))
        self.assertTrue(st["active"])
        time.sleep(0.8)
        st = call("GET", "/csr/v1/status")[1]
        self.assertEqual((st["active"], st["applied"], st["leaseRemainingS"]), (False, False, 0.0))
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=10 ** 9))
        self.assertTrue(st["active"] and st["leaseRemainingS"] <= 30)

    def test_applied_follows_the_state(self):
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=10))
        gen = st["generation"]
        st = wait_for(lambda s: s["applied"])
        last = st["lastReconcile"]
        self.assertTrue(st["applied"])                                  # no broker answered: none of that is an error
        self.assertEqual((last["generation"], last["created"], len(last["unreachable"]), last["pendingBackfill"], last["errors"]),
                         (gen, 0, 7, [], []))
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=10))
        self.assertEqual(st["generation"], gen, "the same state again only renews the lease")
        c, st = call("PUT", "/csr/v1/swarm", state(4, lease=10))
        self.assertEqual((st["generation"], st["plan"]), (gen + 1, {"registrations": 20, "copySubscriptions": 11}))
        st = wait_for(lambda s: s["applied"] and s["lastReconcile"]["generation"] == gen + 1)
        self.assertTrue(st["applied"])
        c, st = call("PUT", "/csr/v1/swarm", state(3, lease=10))
        self.assertEqual(st["formerBrokers"], ["dev4-ddm", "dev4-nds"], "the brokers of a device that left are still cleaned")
        c, st = call("PUT", "/csr/v1/swarm", state(3, era=2, lease=0))
        self.assertEqual((st["active"], st["applied"]), (False, False), "passive is never applied")

    def test_plan_and_discover(self):
        call("PUT", "/csr/v1/swarm", state(3))
        c, p = call("GET", "/csr/v1/plan")
        self.assertEqual(p["counts"], {"registrations": 12, "copySubscriptions": 8})
        self.assertEqual(set(p["registrations"]), {"dev1-nds", "dev1-ddm", "dev2-nds", "dev2-ddm", "dev3-nds", "dev3-ddm", "laptop-broker"})
        self.assertEqual(p["copySubscriptions"]["dev1-ddm"][0]["q"], "issuedBy==%22dev1%22")
        c, d = call("GET", "/csr/discover?type=DeviceKPI")
        self.assertEqual((c, d["class"], [s["role"] for s in d["sources"]]), (200, "device", ["copy"] * 2 + ["origin"] * 3))
        c, d = call("GET", "/csr/v1/discover?type=GameResult")
        self.assertEqual([s["role"] for s in d["sources"]], ["origin", "copy", "copy"])
        c, d = call("GET", "/csr/v1/discover?type=Nope")
        self.assertEqual((d["class"], d["sources"]), (None, []))
        self.assertEqual(call("GET", "/csr/v1/discover")[0], 400)

    def test_what_it_refuses(self):
        bad = state(2)
        bad["members"][0]["id"] = "did:key:z6Mk"
        c, r = call("PUT", "/csr/v1/swarm", bad)
        self.assertTrue(c == 400 and "ndsBrokerId" in r["error"], r)
        bad["members"][0].update(ndsBrokerId="alpha-nds", ddmBrokerId="alpha-ddm")
        c, st = call("PUT", "/csr/v1/swarm", bad)
        self.assertTrue(c == 200 and "did:key:z6Mk" in st["members"], st)
        self.assertEqual(call("GET", "/csr/v1/swarm")[1]["members"][1]["ndsBrokerId"], "alpha-nds")
        dup = state(2)
        dup["members"][1]["id"] = "dev1"
        for body in ({"era": "x"}, {"era": 1, "members": "dev1"}, dup, state(2, lease=-1),
                     {"era": 1, "members": [{"id": "dev1", "nds": "dev1-nds:1026", "ddm": "http://dev1-ddm:1026"}]}):
            self.assertEqual(call("PUT", "/csr/v1/swarm", body)[0], 400, body)
        self.assertEqual(call("GET", "/nope")[0], 404)


if __name__ == "__main__":
    unittest.main(verbosity=2)
