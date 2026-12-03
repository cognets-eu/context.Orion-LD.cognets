"""The Context Source Registry as a service: one container per Full device.

It is told the swarm state by the block that holds the lock on its device and does the rest
itself. It acts (reconciles the federation) only while BOTH hold:

  * the swarm state names its own device (CSR_DEVICE_ID) as Leader, and
  * the lease that came with that state has not run out.

Everything else is passive: a CSR on a device that does not lead, or whose lock block stopped
renewing (crashed, frozen, cut off), changes nothing on any broker. The lease is counted on the
monotonic clock, which keeps running while a container is frozen, so a Leader that comes back
after a freeze finds its lease lapsed. A pass that is under way checks before every change.

HTTP API (README.md has the bodies):

  PUT  /csr/v1/swarm        the swarm state + leaseS             <- the one call a block must make
  GET  /csr/v1/swarm        the state as last given
  POST /csr/v1/reconcile    run a pass now
  GET  /csr/v1/status       active?, lease, last pass, recent events
  GET  /csr/v1/plan         the registrations and copy subscriptions every broker should hold
  GET  /csr/v1/discover     ?type=T : which brokers hold entities of type T (also at /csr/discover)
  GET  /csr/v1/health       liveness
"""

import collections
import json
import logging
import os
import sys
import threading
import time
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import __version__, federation, ngsild, settings

log = logging.getLogger("csr")


def mono():
    return time.monotonic()


class Registry:
    def __init__(self, device_id, context_url):
        self.device_id, self.context_url = device_id, context_url
        self.lk = threading.Lock()
        self.swarm = federation.Swarm()
        self.generation = 0           # counts the changes of the swarm state: which state a pass applied
        self.lease_until = 0.0        # monotonic; 0 = no lease
        self.updated_at = None        # monotonic time of the last PUT /swarm
        self.former = {}              # broker id -> (url, monotonic time it left the swarm state)
        self.pending = set()          # copy subscriptions whose target is still owed a backfill (reconcile thread only)
        self.noted = None             # what the last "federation:" event said, so a repeating error is said once
        self.kick = threading.Event()
        self.announced = False        # the last event said "ACTIVE"
        self.passes = 0
        self.last_reconcile = None
        self.events = collections.deque(maxlen=50)

    # ------------------------------------------------------------------ state

    def event(self, msg, *args):
        text = msg % args if args else msg
        self.events.append(f"{ngsild.now_iso()[11:19]} {text}")
        log.info(text)

    def _active(self):  # with self.lk held
        return self.swarm.era > 0 and self.swarm.leader == self.device_id and mono() < self.lease_until

    def active(self):
        with self.lk:
            return self._active()

    def put_swarm(self, body):
        swarm = federation.Swarm.from_json(body)
        lease = body.get("leaseS", 0)
        if isinstance(lease, bool) or not isinstance(lease, (int, float)) or lease < 0:
            raise federation.InvalidSwarm("'leaseS' must be a number of seconds >= 0")
        with self.lk:
            was_active, old = self._active(), self.swarm
            changed = swarm != old
            if changed:
                self.generation += 1
                now, new = mono(), swarm.brokers()
                for name, url in old.brokers().items():
                    if name not in new:
                        self.former[name] = (url, now)      # may still hold our objects: keep cleaning it
                for name in new:
                    self.former.pop(name, None)
            self.swarm, self.updated_at = swarm, mono()
            leads = swarm.era > 0 and swarm.leader == self.device_id
            self.lease_until = mono() + min(lease, settings.MAX_LEASE_S) if leads and lease > 0 else 0.0
            is_active = self._active()
        if changed and swarm.era < old.era:
            self.event("era went back from %s to %s: accepted, the lock block of this device is the authority", old.era, swarm.era)
        if is_active and not self.announced:
            self.announced = True
            self.event("ACTIVE: %s leads era %s (%d members, replica %s)", self.device_id, swarm.era,
                       len(swarm.members), swarm.replica or "-")
        elif self.announced and not is_active:
            self.announced = False
            self.event("passive: %s", f"era {swarm.era} is led by {swarm.leader or 'nobody'}" if not leads
                       else "the state came without a lease")
        if is_active and (changed or not was_active):
            self.kick.set()
        return self.status()

    def status(self):
        with self.lk:
            s, active, former, gen = self.swarm, self._active(), sorted(self.former), self.generation
            lease = max(0.0, self.lease_until - mono())
            age = None if self.updated_at is None else mono() - self.updated_at
        regs, subs = federation.desired_plan(s).counts()
        last = self.last_reconcile
        # applied: a complete pass has run for exactly the state held now, without errors. A backfill that fails
        # stays pending and fails again on the next pass, so this does not turn true before it went through.
        # Brokers that do not answer are not errors: they are listed in lastReconcile.unreachable and retried.
        applied = bool(active and last and last["generation"] == gen and not last["errors"])
        return {"device": self.device_id, "version": __version__, "active": active, "applied": applied, "generation": gen,
                "era": s.era, "leader": s.leader, "replica": s.replica,
                "members": [m.id for m in s.members], "observers": [o.id for o in s.observers],
                "leaseRemainingS": round(lease, 2), "updatedAgoS": None if age is None else round(age, 2),
                "plan": {"registrations": regs, "copySubscriptions": subs},
                "formerBrokers": former, "lastReconcile": self.last_reconcile, "events": list(self.events)[-15:],
                "config": {"contextUrl": self.context_url, "swarmTypes": settings.SWARM_TYPES,
                           "deviceTypes": settings.DEVICE_TYPES, "originAttribute": settings.ORIGIN_ATTR,
                           "reconcilePeriodS": settings.RECONCILE_PERIOD_S, "retireGraceS": settings.RETIRE_GRACE_S,
                           "maxLeaseS": settings.MAX_LEASE_S}}

    def plan(self):
        with self.lk:
            s = self.swarm
        p = federation.desired_plan(s)
        regs, subs = p.counts()
        return {"era": s.era, "leader": s.leader, "replica": s.replica,
                "counts": {"registrations": regs, "copySubscriptions": subs},
                "registrations": {b: list(v.values()) for b, v in p.registrations.items()},
                "copySubscriptions": {b: list(v.values()) for b, v in p.subscriptions.items()}}

    # ------------------------------------------------------------------ reconcile

    def reconcile_once(self):
        with self.lk:
            if not self._active():
                if self.announced:   # nobody said so: the lock block simply stopped renewing
                    self.announced = False
                    self.event("passive: the lease ran out %.1f s ago, no swarm state for %.1f s",
                               mono() - self.lease_until, mono() - self.updated_at)
                return
            swarm, generation = self.swarm, self.generation
            now = mono()
            self.former = {n: f for n, f in self.former.items() if now - f[1] < settings.FORMER_TTL_S}
            former = {n: url for n, (url, _) in self.former.items()}

        def guard():
            with self.lk:
                ok = self._active() and self.swarm.era == swarm.era
            if not ok:
                raise federation.Fenced()

        t0 = mono()
        try:
            plan, report = federation.reconcile(swarm, self.context_url, former, guard, self.pending)
        except federation.Fenced:
            self.event("pass stopped: no longer the acting Leader of era %s", swarm.era)
            return
        with self.lk:
            for name in report.empty:        # a former broker that answered and is clean: done with it
                self.former.pop(name, None)
            self.passes += 1
            n = self.passes
        regs, subs = plan.counts()
        self.last_reconcile = {"pass": n, "at": ngsild.now_iso(), "era": swarm.era, "generation": generation,
                               "seconds": round(mono() - t0, 2),
                               "registrations": regs, "copySubscriptions": subs,
                               "created": len(report.created), "revived": len(report.revived),
                               "retired": len(report.retired), "deleted": len(report.deleted),
                               "backfilled": report.backfilled, "pendingBackfill": report.pending,
                               "unreachable": sorted(set(report.unreachable)),
                               "errors": report.errors[:5], "summary": report.summary()}
        note = (report.summary(), tuple(report.errors[:5]))
        if report.changed() or (report.errors and note != self.noted):
            self.event("federation: %s", report.summary())
            for e in report.errors[:5]:
                log.warning("reconcile: %s", e)
        self.noted = note

    def run(self):
        """A pass on every kick (the swarm state changed, POST /reconcile) and every RECONCILE_PERIOD_S."""
        while True:
            self.kick.wait(settings.RECONCILE_PERIOD_S)
            self.kick.clear()
            try:
                self.reconcile_once()
            except Exception:  # noqa: BLE001 - never let a pass kill the loop
                log.exception("reconcile pass failed")

    # ------------------------------------------------------------------ HTTP API

    def handle(self, method, path, query, body):
        if path in ("/csr/v1/health", "/health") and method == "GET":
            return 200, {"status": "ok", "device": self.device_id, "active": self.active()}
        if path == "/csr/v1/swarm":
            if method in ("PUT", "POST"):
                return 200, self.put_swarm(body)
            if method == "GET":
                with self.lk:
                    return 200, self.swarm.to_json()
        if path == "/csr/v1/status" and method == "GET":
            return 200, self.status()
        if path == "/csr/v1/plan" and method == "GET":
            return 200, self.plan()
        if path == "/csr/v1/reconcile" and method == "POST":
            if not self.active():
                return 409, {"accepted": False, "active": False,
                             "error": f"passive: only the CSR of the acting Leader reconciles (this is {self.device_id})"}
            self.kick.set()
            return 202, {"accepted": True, "active": True}
        if path in ("/csr/v1/discover", "/csr/discover") and method == "GET":
            etype = (query.get("type") or [""])[0]
            if not etype:
                return 400, {"error": "give the entity type: ?type=DeviceKPI"}
            with self.lk:
                s = self.swarm
            return 200, federation.discover(s, etype)
        return 404, {"error": f"no route {method} {path}"}


def serve(registry, port):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def _do(self, method):
            url = urllib.parse.urlsplit(self.path)
            length = int(self.headers.get("content-length") or 0)
            raw = self.rfile.read(length) if length else b""
            try:
                body = json.loads(raw) if raw else {}
                status, out = registry.handle(method, url.path.rstrip("/") or "/", urllib.parse.parse_qs(url.query), body)
            except (federation.InvalidSwarm, json.JSONDecodeError) as e:
                status, out = 400, {"error": str(e)}
            except Exception as e:  # noqa: BLE001
                log.exception("request %s %s", method, self.path)
                status, out = 500, {"error": str(e)}
            data = json.dumps(out).encode()
            self.send_response(status)
            self.send_header("content-type", "application/json")
            self.send_header("content-length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._do("GET")

        def do_POST(self):
            self._do("POST")

        def do_PUT(self):
            self._do("PUT")

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request, client_address):
            pass  # the caller gave up: nothing to report

    server = Server(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()
    return server


def healthcheck():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{settings.PORT}/csr/v1/health", timeout=2) as r:
            return 0 if r.status == 200 else 1
    except OSError:
        return 1


def main():
    if "--healthcheck" in sys.argv[1:]:
        sys.exit(healthcheck())
    device_id, context_url = os.environ.get("CSR_DEVICE_ID"), os.environ.get("CSR_CONTEXT_URL")
    if not device_id or not context_url:
        sys.exit("CSR_DEVICE_ID (the id of the device this CSR runs on) and CSR_CONTEXT_URL (the swarm's JSON-LD "
                 "@context) are required")
    level = (os.environ.get("CSR_LOG_LEVEL") or "INFO").upper()
    logging.basicConfig(level=getattr(logging, level, logging.INFO),
                        format=f"%(asctime)s {device_id}-csr %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("urllib3").setLevel(logging.ERROR)
    registry = Registry(device_id, context_url)
    serve(registry, settings.PORT)
    log.info("Context Source Registry %s of %s listening on :%s, passive until its device leads "
             "(swarm types %s; device types %s)", __version__, device_id, settings.PORT,
             ", ".join(settings.SWARM_TYPES), ", ".join(settings.DEVICE_TYPES))
    registry.run()
