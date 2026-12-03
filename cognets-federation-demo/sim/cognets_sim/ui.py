"""Web console of the demo: a live map of the broker federation, with controls.

    http://localhost:8090      (published on 127.0.0.1 only - see below)

What it does
  * polls every agent and every broker about once a second, like `swarmctl watch`,
    and serves the result as one JSON snapshot to the page in ui/;
  * answers queries on any broker (federated or local=true) and tells, for each
    entity, whether the broker holds it or fetched it through a registration;
  * lists the subscriptions and registrations a broker holds, or fetches one, with
    the same client as the federation code, and the curl that repeats the request;
  * drives the swarm by running swarmctl itself (found, elect, resign, deploy, verify,
    probe, findings) and the scenarios (scenarios.py), so the page shows the same
    output as a terminal;
  * switches devices off/on, cuts them off, adds any number and removes any of them,
    through the Docker Engine API (devices.py).

The Docker socket is mounted into this container. Whoever reaches the port controls
Docker on this machine, so the port is published on 127.0.0.1 only, and the API only
answers pages served from localhost.

Demo tooling, like everything in cognets_sim except federation.py.
"""

import collections
import datetime
import json
import logging
import mimetypes
import os
import re
import shlex
import signal
import subprocess
import sys
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

from . import config as C
from . import federation, ngsild
from .devices import MAX_DEVICES, PARTS, DeviceControl, Docker, DockerError
from .ngsild import simplify
from .scenarios import CATALOGUE

log = logging.getLogger("ui")

STATIC_DIR = os.environ.get("UI_STATIC_DIR", "/ui")
PORT = 8090
ALL_TYPES = C.SWARM_TYPES + C.DEVICE_TYPES + C.LOCAL_TYPES
CLASS_OF = {**{t: "swarm" for t in C.SWARM_TYPES}, **{t: "device" for t in C.DEVICE_TYPES},
            **{t: "local" for t in C.LOCAL_TYPES}}
ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"} | set(filter(None, os.environ.get("UI_ALLOWED_HOSTS", "").split(",")))
SERVICE_NAME = re.compile(r"^[A-Za-z0-9_-]{1,40}$")


def now_s():
    return time.time()


# ============================================================================ events

class Events:
    """What happened, merged from the agents' own event lists and from what the console sees or does."""

    WARN = re.compile(r"evict|lost the majority|no renew|fail|crash|guard|unreachable|cut off|switched off|refused", re.I)
    ROLE = re.compile(r"LEADER|took over|stepped down|admitted|joined the swarm|left the swarm|resigned|election")

    def __init__(self):
        self.items = collections.deque(maxlen=400)
        self.seen = set()
        self.seq = 0
        self.lk = threading.Lock()

    def add(self, src, text, level=None, at=None):
        with self.lk:
            self.seq += 1
            if level is None:  # reconciler reports are changes of the federation, not failures
                level = ("role" if text.startswith("federation:") or self.ROLE.search(text) else
                         "warn" if self.WARN.search(text) else "info")
            self.items.append({"seq": self.seq, "at": at or now_s(), "src": src, "text": text, "level": level})

    def add_agent_lines(self, dev, lines):
        """Agent events are 'HH:MM:SS text' in UTC; each one is taken once."""
        for line in lines or []:
            if (dev, line) in self.seen:
                continue
            self.seen.add((dev, line))
            at = None
            m = re.match(r"^(\d\d):(\d\d):(\d\d) (.*)$", line)
            if m:
                now = datetime.datetime.now(datetime.timezone.utc)
                t = now.replace(hour=int(m[1]), minute=int(m[2]), second=int(m[3]), microsecond=0)
                if t > now + datetime.timedelta(minutes=1):
                    t -= datetime.timedelta(days=1)
                at, line = t.timestamp(), m[4]
            self.add(dev, line, at=at)

    def recent(self, n=150):
        with self.lk:
            return sorted(self.items, key=lambda e: (e["at"], e["seq"]))[-n:]


# ============================================================================ devices (Docker)

class Devices:
    """Device actions from the page, run in the background; `busy` says what each device is doing."""

    VERB = {"on": "Switching on", "off": "Switching off", "cut": "Cutting off", "restore": "Restoring",
            "remove": "Removing", "add": "Adding"}

    def __init__(self, cfg, events):
        self.cfg, self.events = cfg, events
        self.ctl = DeviceControl(cfg)
        self.docker = self.ctl.docker
        self.busy = {}
        self.lk = threading.Lock()

    def act(self, dev, action):
        if not self.docker.ok:
            raise ValueError(self.docker.error)
        if action not in self.VERB:
            raise ValueError(f"unknown action: {action}")
        with self.lk:
            if action == "add":
                dev = self.ctl.next_free(exclude=set(self.busy))
                if not dev:
                    raise ValueError(f"{MAX_DEVICES} devices exist already (MAX_DEVICES)")
                action = "on"
            elif not self.cfg.has(dev or ""):
                raise ValueError(f"not a device: {dev}")
            if dev in self.busy:
                raise ValueError(f"{dev} is busy: {self.busy[dev]['verb'].lower()}")
            self.busy[dev] = {"verb": "Adding" if action == "on" and self.ctl.power(dev) == "absent" else self.VERB[action],
                              "step": None}
        self.events.add("console", f"{self.busy[dev]['verb'].lower()} {dev}", level="info")
        threading.Thread(target=self._run, args=(dev, action), daemon=True).start()
        return dev

    def _run(self, dev, action):
        def step(text):
            with self.lk:
                self.busy[dev] = dict(self.busy[dev], step=text)
        try:
            if action in ("on", "remove"):
                ans = getattr(self.ctl, action)(dev, step=step)
                if action == "remove" and ans and not ans.get("ok"):
                    self.events.add("console", f"{dev} could not leave the swarm first ({ans.get('error')}); "
                                               "deleted anyway, the Leader evicts it", level="warn")
            else:
                getattr(self.ctl, action)(dev)
            if action == "remove":
                self.events.add("console", f"removed {dev} (containers and data deleted)", level="info")
        except Exception as e:  # noqa: BLE001 - reported on the page
            log.exception("%s %s", action, dev)
            self.events.add("console", f"{action} {dev} failed: {e}", level="warn")
        finally:
            with self.lk:
                self.busy.pop(dev, None)


# ============================================================================ jobs: swarmctl and scenarios

class Jobs:
    """One swarmctl command or scenario at a time, its output kept for the page's console."""

    def __init__(self, events):
        self.events = events
        self.job = None
        self.seq = 0
        self.lk = threading.Lock()

    def start(self, module, args):
        with self.lk:
            if self.job and self.job["running"]:
                raise ValueError(f"'{self.job['label']}' is still running")
            self.seq += 1
            label = ("scenario " + " ".join(args[1:])) if module == "scenarios" else "swarmctl " + " ".join(args)
            self.job = {"id": self.seq, "label": label, "lines": [], "running": True, "exit": None, "started": now_s(),
                        "proc": None, "result": None}
            job = self.job
        self.events.add("console", label, level="info")
        threading.Thread(target=self._run, args=(job, module, args), daemon=True).start()
        return job["id"]

    def _run(self, job, module, args):
        try:
            p = subprocess.Popen([sys.executable, "-u", "-m", f"cognets_sim.{module}", *args], cwd="/app",
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
            job["proc"] = p
            for line in p.stdout:
                line = ANSI.sub("", line.rstrip("\n"))
                job["lines"].append(line)
                if line.startswith("RESULT "):
                    job["result"] = line[7:]
            job["exit"] = p.wait()
        except OSError as e:
            job["lines"].append(f"could not run {module}: {e}")
            job["exit"] = 1
        job["running"] = False
        if job["result"]:
            self.events.add("console", f"{job['label']}: {job['result']}", level="info" if job["exit"] == 0 else "warn")

    def stop(self):
        j = self.job
        if not j or not j["running"] or not j["proc"]:
            raise ValueError("nothing is running")
        j["proc"].send_signal(signal.SIGTERM)  # scenarios clean up (restore what they cut off), then exit
        return {"ok": True}

    def view(self, since=0):
        j = self.job
        if not j:
            return {"id": 0}
        return {"id": j["id"], "label": j["label"], "running": j["running"], "exit": j["exit"], "result": j["result"],
                "since": since, "lines": j["lines"][since:]}


def job_request(cfg, body):
    """Validate a job request from the page: (module, arguments)."""
    def dev(key):
        d = body.get(key)
        if not cfg.has(d or ""):
            raise ValueError(f"not a device: {d}")
        return d

    def service():
        s = str(body.get("service", ""))
        if not SERVICE_NAME.match(s):
            raise ValueError("service name: 1-40 letters, digits, - or _")
        return s
    cmd = body.get("cmd")
    if cmd in ("verify", "probe", "findings", "status", "reconcile", "resign"):
        return "swarmctl", [cmd]
    if cmd == "federation":
        return "swarmctl", ["federation", "--details"]
    if cmd == "found":
        return "swarmctl", ["found", "--leader", dev("leader")] + (["--replica", dev("replica")] if body.get("replica") else [])
    if cmd == "elect":
        return "swarmctl", ["elect", "--leader", dev("leader")]
    if cmd == "deploy":
        n = int(body.get("submodels", 3))
        if not 1 <= n <= 12:
            raise ValueError("submodels: 1 to 12")
        return "swarmctl", ["deploy", service(), "--submodels", str(n)]
    if cmd == "service":
        return "swarmctl", ["service", service()]
    if cmd == "scenario":
        name = body.get("name")
        if name not in {c["name"] for c in CATALOGUE}:
            raise ValueError(f"unknown scenario: {name}")
        args = ["run", name]
        if body.get("count") not in (None, ""):
            n = int(body["count"])
            if not 1 <= n <= MAX_DEVICES:
                raise ValueError(f"count: 1 to {MAX_DEVICES}")
            args += ["--count", str(n)]
        if body.get("device"):
            args += ["--device", dev("device")]
        return "scenarios", args
    raise ValueError(f"unknown command: {cmd}")


# ============================================================================ snapshot

def reg_record(g):
    src, dst = g["id"][len(federation.REG_PREFIX):].split(":", 1)
    retiring = federation.is_retired(g)
    return {"id": g["id"], "src": src, "dst": dst,
            "purpose": "laptop" if src == "laptop-broker" else "local" if src.endswith("-nds") else "mesh",
            "types": [] if retiring else [e.get("type") for i in g.get("information", []) for e in i.get("entities", [])],
            "retiring": retiring, "retiredFor": round(federation.retired_age_s(g)) if retiring else None}


def sub_record(s):
    kind, src, dst = s["id"][len(federation.SUB_PREFIX):].split(":", 2)
    n = s.get("notification", {})
    retiring = federation.is_retired(s)
    return {"id": s["id"], "kind": kind, "src": src, "dst": dst, "types": [e.get("type") for e in s.get("entities", [])],
            "q": s.get("q"), "retiring": retiring, "retiredFor": round(federation.retired_age_s(s)) if retiring else None,
            "active": s.get("isActive", True) and not retiring, "sent": n.get("timesSent", 0),
            "failed": n.get("timesFailed", 0), "last": n.get("lastNotification"), "lastFailure": n.get("lastFailure"),
            "status": n.get("status")}


def plan_ids(plan):
    out = {}
    for b, objs in list(plan.registrations.items()) + list(plan.subscriptions.items()):
        out.setdefault(b, []).extend(objs)
    return out


def swarm_view(sts):
    """(era, leader, replica, members, acting leader state) - the same reading as swarmctl."""
    acting = [s for s in sts.values() if s and s.get("role") == "leader"]
    if acting:
        s = max(acting, key=lambda x: x["era"])
    else:
        known = [s for s in sts.values() if s and s.get("era", 0) > 0 and s.get("role") != "left"]
        if not known:
            return 0, None, None, [], None
        s = max(known, key=lambda x: x["era"])
    return s["era"], s["leader"], s.get("replica"), s.get("members") or [], (s if s.get("role") == "leader" else None)


class Monitor:
    def __init__(self, cfg, events, devices, jobs):
        self.cfg, self.events, self.devices, self.jobs = cfg, events, devices, jobs
        self.docker = devices.docker
        self.pool = ThreadPoolExecutor(max_workers=48)
        self.brokers = {}
        self.agent_http = {}
        self.last_objects = {}   # broker -> (regs, subs, at): kept while a broker does not answer
        self.prev_restarts, self.prev_power = {}, {}
        self.last_members = []
        self.snapshot = {"ready": False}

    def run(self):
        while True:
            t0 = time.monotonic()
            try:
                self.snapshot = self.poll()
            except Exception:  # noqa: BLE001
                log.exception("poll")
            time.sleep(max(0.15, 1.0 - (time.monotonic() - t0)))

    # -- collection ---------------------------------------------------------------------------

    def _containers(self):
        if not self.docker.ok:
            return None, None
        try:
            cs = self.docker.containers()
            infos = dict(zip(cs, self.pool.map(lambda c: self.docker.inspect(c["Id"]), cs.values())))
        except (OSError, DockerError) as e:
            log.warning("docker: %s", e)
            return None, None
        out = {}
        for svc, c in cs.items():
            st = infos[svc].get("State", {})
            published = (infos[svc].get("NetworkSettings") or {}).get("Ports") or {}
            port = next((b["HostPort"] for k in ("1026/tcp", "8080/tcp", "8220/tcp") for b in (published.get(k) or []) if b.get("HostPort")), None)
            out[svc] = {"state": c["State"], "health": (st.get("Health") or {}).get("Status"),
                        "restarts": infos[svc].get("RestartCount", 0), "startedAt": st.get("StartedAt"), "port": port}
        return out, cs

    def _broker_client(self, name):
        if name not in self.brokers:
            self.brokers[name] = ngsild.Broker(name, self.cfg.broker_url(name), self.cfg.context_url, timeout=(0.3, 1.0))
        return self.brokers[name]

    def _agent(self, dev):
        s = self.agent_http.setdefault(dev, requests.Session())
        try:
            return s.get(self.cfg.device(dev).agent + "/state", timeout=(0.3, 0.7)).json()
        except (requests.RequestException, ValueError):
            return None

    def _broker(self, name):
        b = self._broker_client(name)
        try:
            regs = b.list_registrations(federation.REG_PREFIX)
            subs = b.list_subscriptions(federation.SUB_PREFIX)
            ents = b.query(ALL_TYPES, local=True)
            return regs, subs, ents, b.uptime_s()
        except ngsild.BrokerError:
            return None

    def poll(self):
        cfg = self.cfg
        cs, raw = self._containers()
        present = self.devices.ctl.present(raw) if raw is not None else []
        busy = dict(self.devices.busy)
        dev_ids = cfg.device_ids(extra=list(present) + list(self.last_members) + list(busy))

        def running(svc):
            return cs is None or (cs.get(svc) or {}).get("state") == "running"
        agents_f = {d: self.pool.submit(self._agent, d) for d in dev_ids if running(f"{d}-agent")}
        sts = {d: f.result() for d, f in agents_f.items()}
        era, leader, replica, members, ls = swarm_view(sts)
        missing = [m for m in members if m not in sts and cfg.has(m) and running(f"{m}-agent")]
        sts.update({d: f.result() for d, f in {m: self.pool.submit(self._agent, m) for m in missing}.items()})
        if missing:
            dev_ids = cfg.device_ids(extra=dev_ids + missing)
        self.last_members = list(members)

        names = [n for d in dev_ids for n in (f"{d}-nds", f"{d}-ddm")] + ["laptop-broker"]
        brokers_f = {n: self.pool.submit(self._broker, n) for n in names if running(n)}
        res = {n: f.result() for n, f in brokers_f.items()}
        for d, s in sts.items():
            if s:
                self.events.add_agent_lines(d, s.get("events"))

        brokers = {}
        for n in names:
            r = res.get(n)
            dev, kind = (None, "laptop") if n == "laptop-broker" else n.rsplit("-", 1)
            rec = {"name": n, "device": dev, "kind": kind, "container": (cs or {}).get(n) if cs is not None else None,
                   "reachable": r is not None, "uptime": None, "stale": False, "regs": [], "subs": [],
                   "counts": {"swarm": 0, "device": 0, "local": 0}, "byType": {}}
            if r is not None:
                regs, subs, ents, up = r
                self.last_objects[n] = (regs, subs, now_s())
                rec["uptime"] = up
                for e in ents:
                    rec["byType"][e["type"]] = rec["byType"].get(e["type"], 0) + 1
                    rec["counts"][CLASS_OF.get(e["type"], "local")] += 1
            elif n in self.last_objects and (cs is None or n in cs):
                regs, subs, _ = self.last_objects[n]
                rec["stale"] = True
            else:
                regs, subs = [], []
            rec["regs"] = [reg_record(g) for g in regs]
            rec["subs"] = [sub_record(s) for s in subs]
            brokers[n] = rec

        devices = []
        for d in dev_ids:
            parts = {p: (cs or {}).get(f"{d}-{p}") for p in PARTS} if cs is not None else None
            devices.append({"id": d, "parts": parts, "power": self._power(parts), "busy": dict(busy[d]) if d in busy else None,
                            "agent": sts.get(d), "member": d in members, "listed": cfg.listed(d)})
        self._diff_events(cs, devices)

        plan = None
        if era and leader and members:
            p = federation.desired_plan(cfg, members, leader, replica)
            regs_n, subs_n = p.counts()
            plan = {"registrations": regs_n, "subscriptions": subs_n, "ids": plan_ids(p)}
        job = self.jobs.job
        return {
            "ready": True, "at": now_s(), "image": os.environ.get("ORION_LD_IMAGE", "?"),
            "docker": {"ok": self.docker.ok, "error": self.docker.error, "project": self.docker.project},
            "maxDevices": MAX_DEVICES, "present": len(present),
            "swarm": {"era": era, "leader": leader, "replica": replica, "members": members, "acting": bool(ls),
                      "round": (ls or {}).get("round"), "membership": (ls or {}).get("membership"),
                      "lastReconcile": (ls or {}).get("lastReconcile")},
            "plan": plan, "devices": devices, "brokers": brokers, "containers": cs or {}, "events": self.events.recent(),
            "types": {"swarm": C.SWARM_TYPES, "device": C.DEVICE_TYPES, "local": C.LOCAL_TYPES},
            "timing": {"leaseTimeoutS": C.LEASE_TIMEOUT_S, "evictAfterS": C.EVICT_AFTER_S,
                       "retireGraceS": federation.RETIRE_GRACE_S, "kpiPeriodS": C.KPI_PERIOD_S},
            "job": None if not job else {"id": job["id"], "label": job["label"], "running": job["running"],
                                         "exit": job["exit"], "result": job["result"], "lines": len(job["lines"])},
        }

    @staticmethod
    def _power(parts):
        if parts is None:
            return "unknown"
        return DeviceControl.power_of({p: ({"State": c["state"]} if c else None) for p, c in parts.items()})

    def _diff_events(self, cs, devices):
        for svc, c in (cs or {}).items():
            prev = self.prev_restarts.get(svc)
            expected = svc == "findings-broker"  # the F-N reproducer crashes it on purpose
            note = " - expected: the F-N reproducer crashes it on purpose" if expected else ""
            if prev is not None and c["restarts"] > prev:
                self.events.add("docker", f"{svc} crashed and was restarted by Docker (restart {c['restarts']}){note}",
                                "info" if expected else "warn")
            elif prev is None and c["restarts"]:
                self.events.add("docker", f"{svc} has been restarted {c['restarts']} time(s) by Docker after a crash{note}",
                                "info" if expected else "warn")
            self.prev_restarts[svc] = c["restarts"]
        words = {"on": "running", "off": "switched off", "cut": "cut off (containers frozen)", "absent": "gone (no containers)",
                 "partial": "partly running"}
        for d in devices:
            prev = self.prev_power.get(d["id"])
            if prev is not None and prev != d["power"] and d["power"] in words and not (prev == "absent" and d["power"] == "partial"):
                self.events.add("docker", f"{d['id']} is {words[d['power']]}",
                                "warn" if d["power"] in ("cut", "off") else "info")
            self.prev_power[d["id"]] = d["power"]


# ============================================================================ queries

def run_query(cfg, snapshot, broker, types, local, entity_id):
    """Timed query on one broker, plus where each returned entity is held.

    A federated answer merges the broker's own data with what it fetched through its
    registrations; to show which is which, the broker and every registered source are
    asked again with local=true (after the timed query, so the timing is not affected).
    """
    known = set(snapshot.get("brokers", {})) | set(cfg.all_broker_names())
    if broker not in known:
        raise ValueError(f"unknown broker {broker}")
    types = [t for t in types if t in ALL_TYPES] or ALL_TYPES
    b = ngsild.Broker(broker, cfg.broker_url(broker), cfg.context_url, timeout=(0.7, 15))
    t0 = time.monotonic()
    try:
        if entity_id:
            e = b.get_entity(entity_id, local=local)
            res = [] if e is None else [e]
        else:
            res = b.query_each(types, local=local)
        error = None
    except ngsild.BrokerError as e:
        res, error = [], str(e)
    ms = round((time.monotonic() - t0) * 1000)
    found_types = sorted({e["type"] for e in res}) or types
    regs = [] if local else [g for g in (snapshot.get("brokers", {}).get(broker, {}).get("regs") or [])
                             if not g["retiring"] and set(g["types"]) & set(found_types)]

    def local_ids(name, tps):
        lb = ngsild.Broker(name, cfg.broker_url(name), cfg.context_url, timeout=(0.4, 1.5))
        try:
            if entity_id:
                return {entity_id} if lb.get_entity(entity_id, local=True) else set()
            return {e["id"] for e in lb.query_each(tps, local=True)}
        except ngsild.BrokerError:
            return None
    here = {e["id"] for e in res} if local else (local_ids(broker, found_types) or set())
    holders, unreachable = {}, []
    with ThreadPoolExecutor(max_workers=max(1, len(regs))) as pool:
        for g, ids in zip(regs, pool.map(lambda g: local_ids(g["dst"], sorted(set(g["types"]) & set(found_types))), regs)):
            if ids is None:
                unreachable.append(g["dst"])
                continue
            for i in ids:
                holders.setdefault(i, []).append(g["dst"])
    return {"broker": broker, "local": local, "types": types, "id": entity_id, "ms": ms, "error": error,
            "entities": [simplify(e) for e in sorted(res, key=lambda x: (x["type"], x["id"]))],
            "here": sorted(here), "holders": holders, "sources": [{"id": g["id"], "dst": g["dst"]} for g in regs],
            "unreachable": unreachable}


def known_broker(cfg, broker):
    if broker == "laptop-broker":
        return True
    dev, _, kind = broker.rpartition("-")
    return kind in ("nds", "ddm") and cfg.has(dev)


def broker_get(cfg, snapshot, broker, path, params=None):
    """One GET on a broker, sent exactly as the federation code sends it (same client, same
    @context Link header), described so that it can be repeated from a terminal: curl on the
    host port Docker publishes for that broker, if it publishes one."""
    if not known_broker(cfg, broker):
        raise ValueError(f"unknown broker {broker}")
    b = ngsild.Broker(broker, cfg.broker_url(broker), cfg.context_url, timeout=(0.5, 2))
    headers = b._headers(None)
    qs = "?" + urllib.parse.urlencode(params) if params else ""
    port = ((snapshot.get("containers") or {}).get(broker) or {}).get("port")
    curl = None
    if port:
        curl = "curl -s " + shlex.quote(f"http://localhost:{port}{path}{qs}") + "".join(
            " -H " + shlex.quote(f"{k}: {v}") for k, v in headers.items())
    out = {"broker": broker, "request": {"method": "GET", "url": b.url + path + qs, "headers": headers},
           "curl": curl, "status": None, "ms": None, "body": None, "error": None}
    t0 = time.monotonic()
    try:
        r = b.request("GET", path, params=params)
    except ngsild.BrokerError as e:
        out["error"] = str(e)
        return out
    out["ms"], out["status"] = round((time.monotonic() - t0) * 1000), r.status_code
    try:
        out["body"] = r.json() if r.content else None
    except ValueError:
        out["body"], out["error"] = r.text[:20000], "the broker answered with invalid JSON (see finding F-I)"
    if r.status_code >= 400 and not out["error"]:
        out["error"] = f"HTTP {r.status_code}"
    return out


def list_objects(cfg, snapshot, broker, what):
    """Every subscription or registration a broker holds (not only the federation's), as it returns them."""
    path = {"subscriptions": ngsild.SUBSCRIPTIONS, "registrations": ngsild.REGISTRATIONS}.get(what)
    if not path:
        raise ValueError(f"unknown list {what}")
    return broker_get(cfg, snapshot, broker, path, {"limit": "1000"})


def get_object(cfg, snapshot, broker, obj_id):
    """The NGSI-LD payload of one registration or subscription, as the broker returns it."""
    if not re.fullmatch(r"urn:ngsi-ld:[A-Za-z]+:[\w:.\-]+", obj_id or ""):
        raise ValueError("not a registration or subscription id")
    path = ngsild.REGISTRATIONS if obj_id.startswith("urn:ngsi-ld:ContextSourceRegistration:") else ngsild.SUBSCRIPTIONS
    return broker_get(cfg, snapshot, broker, f"{path}/{obj_id}")


# ============================================================================ HTTP

class Console:
    def __init__(self):
        self.cfg = C.Config()
        self.events = Events()
        self.devices = Devices(self.cfg, self.events)
        self.jobs = Jobs(self.events)
        self.monitor = Monitor(self.cfg, self.events, self.devices, self.jobs)
        if self.devices.docker.error:
            log.warning(self.devices.docker.error)
            self.events.add("console", self.devices.docker.error, "warn")

    def handle(self, method, path, query, body):
        q = {k: v[-1] for k, v in urllib.parse.parse_qs(query).items()}
        if method == "GET" and path == "/api/state":
            return 200, self.monitor.snapshot
        if method == "GET" and path == "/api/job":
            return 200, self.jobs.view(int(q.get("since", 0)))
        if method == "GET" and path == "/api/scenarios":
            return 200, {"scenarios": CATALOGUE, "maxDevices": MAX_DEVICES}
        if method == "GET" and path == "/api/query":
            types = [t for t in q.get("type", "").split(",") if t]
            return 200, run_query(self.cfg, self.monitor.snapshot, q.get("broker", ""), types,
                                  q.get("local") in ("1", "true"), q.get("id") or None)
        if method == "GET" and path == "/api/object":
            return 200, get_object(self.cfg, self.monitor.snapshot, q.get("broker", ""), q.get("id", ""))
        if method == "GET" and path == "/api/objects":
            return 200, list_objects(self.cfg, self.monitor.snapshot, q.get("broker", ""), q.get("what", ""))
        if method == "POST" and path == "/api/device":
            dev = self.devices.act(body.get("device"), body.get("action"))
            return 202, {"ok": True, "device": dev}
        if method == "POST" and path == "/api/job":
            module, args = job_request(self.cfg, body)
            return 202, {"id": self.jobs.start(module, args)}
        if method == "POST" and path == "/api/job/stop":
            return 200, self.jobs.stop()
        return 404, {"error": f"no route {method} {path}"}


def serve(console):
    static_root = os.path.realpath(STATIC_DIR)

    class Handler(BaseHTTPRequestHandler):
        def _send(self, status, data, ctype):
            self.send_response(status)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(data)

        def _json(self, status, out):
            self._send(status, json.dumps(out).encode(), "application/json")

        def _static(self, path):
            rel = "index.html" if path in ("", "/") else path.lstrip("/")
            full = os.path.realpath(os.path.join(static_root, rel))
            if not full.startswith(static_root + os.sep) or not os.path.isfile(full):
                return self._json(404, {"error": "not found"})
            with open(full, "rb") as fh:
                self._send(200, fh.read(), mimetypes.guess_type(full)[0] or "application/octet-stream")

        def _local_request(self, method):
            """The API controls Docker: only pages served from localhost may use it.

            Host must be a loopback name (defeats DNS rebinding); a cross-site Origin is refused; a POST must be
            JSON, which a cross-site page cannot send without a CORS preflight this server never grants.
            """
            def loopback(netloc):
                host = urllib.parse.urlsplit("//" + (netloc or "")).hostname or ""
                return host in LOCAL_HOSTS
            if not loopback(self.headers.get("Host")):
                return False
            origin = self.headers.get("Origin")
            if origin and not loopback(urllib.parse.urlsplit(origin).netloc):
                return False
            return method != "POST" or (self.headers.get("Content-Type") or "").startswith("application/json")

        def _do(self, method):
            url = urllib.parse.urlsplit(self.path)
            if not url.path.startswith("/api/"):
                return self._static(url.path) if method == "GET" else self._json(405, {"error": "method not allowed"})
            if not self._local_request(method):
                return self._json(403, {"error": "the console API only answers pages served from localhost"})
            try:
                length = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(length)) if length else {}
                status, out = console.handle(method, url.path, url.query, body)
            except (ValueError, KeyError, DockerError) as e:
                status, out = 400, {"error": str(e)}
            except Exception as e:  # noqa: BLE001
                log.exception("%s %s", method, self.path)
                status, out = 500, {"error": str(e)}
            self._json(status, out)

        def do_GET(self):
            self._do("GET")

        def do_POST(self):
            self._do("POST")

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        daemon_threads = True

        def handle_error(self, request, client_address):
            pass  # a browser tab closed mid-response

    log.info("console on http://localhost:%s (inside the demo network)", PORT)
    Server(("0.0.0.0", PORT), Handler).serve_forever()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s ui %(message)s", datefmt="%H:%M:%S")
    logging.getLogger("urllib3").setLevel(logging.ERROR)
    console = Console()
    threading.Thread(target=console.monitor.run, name="monitor", daemon=True).start()
    serve(console)


if __name__ == "__main__":
    main()
