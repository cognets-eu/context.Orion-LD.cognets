"""Device control through the Docker Engine API: switch off/on, cut off/restore, create, remove.

Used by the web console (ui.py) and by the scenario runner (scenarios.py). Both run in the `ui` container,
where the Docker socket is mounted. A device is five containers of this compose project:
devN-mongo, devN-nds, devN-ddm, devN-csr (the Context Source Registry) and devN-agent (the mock blocks).

Any devN can be created, up to MAX_DEVICES devices at a time: its containers are copies of an existing
device's, renamed. Devices listed in config/swarm.json (dev1-dev5) are also services of docker-compose.yml:
they keep their named volume and host ports 1N026/1N027/1N080/1N220. Devices beyond those exist only as
containers: no host ports above dev9, MongoDB data on tmpfs (gone when the device stops), and
`docker compose ... down --remove-orphans` removes them without leaving volumes behind.

Demo tooling, not a CogNets block.
"""

import http.client
import json
import logging
import os
import re
import socket
import time
import urllib.parse

import requests

from . import config as C

log = logging.getLogger("devices")

DOCKER_SOCKET = "/var/run/docker.sock"
PARTS = ("mongo", "nds", "ddm", "csr", "agent")   # in start order; stopped, frozen and deleted in reverse
MAX_DEVICES = int(os.environ.get("MAX_DEVICES", "10"))


class DockerError(Exception):
    pass


class _UnixConnection(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self._path = path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._path)


class Docker:
    """The handful of Engine API calls needed here (no docker CLI in the image)."""

    def __init__(self, sock=DOCKER_SOCKET):
        self.sock, self.project, self.error = sock, None, None
        try:
            me = self.call("GET", f"/containers/{socket.gethostname()}/json", timeout=5)
            self.project = me["Config"]["Labels"]["com.docker.compose.project"]
        except (OSError, DockerError, KeyError, ValueError) as e:
            self.error = (f"Docker is not reachable through {sock} ({e.__class__.__name__}). "
                          "Devices cannot be switched off, cut off, added or removed from here.")

    @property
    def ok(self):
        return self.project is not None

    def call(self, method, path, body=None, timeout=20, ok=(200, 201, 204, 304)):
        conn = _UnixConnection(self.sock, timeout)
        try:
            conn.request(method, path, body=None if body is None else json.dumps(body),
                         headers={"Content-Type": "application/json"} if body is not None else {})
            r = conn.getresponse()
            data = r.read()
        finally:
            conn.close()
        if r.status not in ok:
            raise DockerError(f"{method} {path.split('?')[0]}: HTTP {r.status} {data[:200].decode(errors='replace')}")
        return json.loads(data) if data else None

    def containers(self):
        """service name -> container summary, for the long-running containers of this compose project."""
        flt = urllib.parse.quote(json.dumps({"label": [f"com.docker.compose.project={self.project}"]}))
        out = {}
        for c in self.call("GET", f"/containers/json?all=1&filters={flt}", timeout=5):
            labels = c.get("Labels") or {}
            if labels.get("com.docker.compose.oneoff") == "True":  # ./swarmctl runs
                continue
            out[labels.get("com.docker.compose.service")] = c
        return out

    def inspect(self, cid):
        return self.call("GET", f"/containers/{cid}/json", timeout=5)

    def post(self, cid, action, timeout=30):
        self.call("POST", f"/containers/{cid}/{action}", timeout=timeout)

    def create_like(self, info, src, dst, keep_volume):
        """Create the container of device `dst` from the inspected container `info` of device `src`.

        Every "<src>-" in names, environment, labels, volumes and network aliases becomes "<dst>-".
        """
        def sub(s):
            return s.replace(f"{src}-", f"{dst}-") if isinstance(s, str) else s
        sn, dn = C.device_number(src), C.device_number(dst)
        cfg, hc = info["Config"], info["HostConfig"]
        env = [f"{e.split('=', 1)[0]}={dst}" if e.split("=", 1)[0] in ("DEVICE_ID", "CSR_DEVICE_ID") else sub(e)
               for e in cfg.get("Env") or []]
        labels = {k: sub(v) for k, v in (cfg.get("Labels") or {}).items()}
        labels["com.docker.compose.config-hash"] = "created-by-console"  # compose re-creates it on its next `up`
        ports = {}
        if dn <= 9:  # host ports 1N026 / 1N027 / 1N080 / 1N220 as in docker-compose.yml
            for port, binds in (hc.get("PortBindings") or {}).items():
                mapped = []
                for b in binds or []:
                    hp = b.get("HostPort") or ""
                    if len(hp) == 5 and hp.startswith(f"1{sn}"):
                        mapped.append({"HostIp": b.get("HostIp", ""), "HostPort": f"1{dn}{hp[2:]}"})
                if mapped:
                    ports[port] = mapped
        binds = []
        for b in hc.get("Binds") or []:
            vol = b.split(":", 1)[0]
            if vol.startswith("/"):
                binds.append(b)              # bind mounts (config, code): shared by every device
            elif keep_volume:
                b = sub(b)
                vol = b.split(":", 1)[0]
                self.call("POST", "/volumes/create", {"Name": vol, "Labels": {
                    "com.docker.compose.project": self.project,
                    "com.docker.compose.volume": vol[len(self.project) + 1:] if vol.startswith(self.project + "_") else vol,
                    "com.docker.compose.version": labels.get("com.docker.compose.version", "")}})
                binds.append(b)
        # Every other VOLUME of the image goes on tmpfs: no anonymous volumes, which `compose down -v` would leave behind
        # for containers it did not create. For dev6 and up that includes MongoDB's data: it lives as long as the container
        # runs, so a device switched off comes back empty and the federation refills it (backfill).
        img = self.call("GET", f"/images/{info['Image']}/json", timeout=5)
        covered = {b.split(":")[1] for b in binds if b.count(":") >= 1}
        tmpfs = {path: "" for path in ((img.get("Config") or {}).get("Volumes") or {}) if path not in covered}
        networks = {n: {"Aliases": [sub(a) for a in (v.get("Aliases") or [])]}
                    for n, v in (info["NetworkSettings"].get("Networks") or {}).items()}
        body = {"Image": cfg["Image"], "Cmd": cfg.get("Cmd"), "Entrypoint": cfg.get("Entrypoint"), "Env": env,
                "Labels": labels, "ExposedPorts": cfg.get("ExposedPorts"), "Healthcheck": cfg.get("Healthcheck"),
                "WorkingDir": cfg.get("WorkingDir") or "", "User": cfg.get("User") or "",
                "HostConfig": {"Binds": binds, "PortBindings": ports, "RestartPolicy": hc.get("RestartPolicy"),
                               "NetworkMode": hc.get("NetworkMode"), "Tmpfs": tmpfs},
                "NetworkingConfig": {"EndpointsConfig": networks}}
        name = sub(info["Name"].lstrip("/"))
        self.call("POST", f"/containers/create?name={name}&platform={img['Os']}/{img['Architecture']}", body)
        return name


class DeviceControl:
    """What scripts/device.sh does, plus creating and removing whole devices. Calls block until done."""

    def __init__(self, cfg, docker=None):
        self.cfg = cfg
        self.docker = docker or Docker()
        self.http = requests.Session()

    def require(self):
        if not self.docker.ok:
            raise DockerError(self.docker.error)

    # -- reading ---------------------------------------------------------------------------------

    def parts(self, dev, containers=None):
        cs = containers if containers is not None else self.docker.containers()
        return {p: cs.get(f"{dev}-{p}") for p in PARTS}

    def present(self, containers=None):
        """Devices that have at least one container, in device-number order."""
        cs = containers if containers is not None else self.docker.containers()
        devs = {svc.rsplit("-", 1)[0] for svc in cs if svc and svc.rsplit("-", 1)[-1] in PARTS}
        return sorted((d for d in devs if C.DEVICE_ID.match(d)), key=C.device_number)

    @staticmethod
    def power_of(parts):
        states = [(c or {}).get("State") for c in parts.values()]
        if all(s is None for s in states):
            return "absent"
        if any(s == "paused" for s in states):
            return "cut"
        if all(s == "running" for s in states):
            return "on"
        if all(s in (None, "exited", "created", "dead") for s in states):
            return "off"
        return "partial"

    def power(self, dev):
        return self.power_of(self.parts(dev))

    def next_free(self, exclude=()):
        """The lowest devN without containers, or None when MAX_DEVICES devices exist already."""
        present = self.present()
        if len(set(present) | set(exclude)) >= MAX_DEVICES:
            return None
        n = 1
        while f"dev{n}" in present or f"dev{n}" in exclude:
            n += 1
        return f"dev{n}" if n <= 99 else None

    # -- acting ----------------------------------------------------------------------------------

    def cut(self, dev):
        self.require()
        for p in reversed(PARTS):
            c = self.parts(dev)[p]
            if c and c["State"] == "running":
                self.docker.post(c["Id"], "pause")

    def restore(self, dev):
        self.require()
        for p in PARTS:
            c = self.parts(dev)[p]
            if c and c["State"] == "paused":
                self.docker.post(c["Id"], "unpause")

    def off(self, dev):
        self.require()
        for p in reversed(PARTS):
            c = self.parts(dev)[p]
            if not c:
                continue
            if c["State"] == "paused":
                self.docker.post(c["Id"], "unpause")
            if c["State"] in ("running", "paused", "restarting"):
                self.docker.post(c["Id"], "stop?t=5", timeout=40)

    def on(self, dev, step=lambda text: None):
        self.require()
        parts = self.parts(dev)
        if not all(parts.values()):
            step("Creating containers")
            self.create(dev, parts)
            parts = self.parts(dev)
        for text, group in (("Starting MongoDB", ["mongo"]), ("Starting NDS and DDM", ["nds", "ddm"]),
                            ("Starting the CSR", ["csr"]), ("Starting the agent", ["agent"])):
            step(text)
            for p in group:
                c = parts[p]
                if c["State"] == "paused":
                    self.docker.post(c["Id"], "unpause")
                elif c["State"] != "running":
                    self.docker.post(c["Id"], "start")
            for p in group:
                self.wait_healthy(parts[p]["Id"])

    def create(self, dev, parts=None):
        if not C.DEVICE_ID.match(dev):
            raise DockerError(f"not a device name: {dev}")
        cs = self.docker.containers()
        parts = parts or self.parts(dev, cs)
        complete = [d for d in self.present(cs) if d != dev and all(f"{d}-{p}" in cs for p in PARTS)]
        if not complete:
            raise DockerError("no complete device to copy the container settings from")
        src = complete[0]
        for p in PARTS:
            if not parts[p]:
                self.docker.create_like(self.docker.inspect(cs[f"{src}-{p}"]["Id"]), src, dev,
                                        keep_volume=self.cfg.listed(dev))
        log.info("created the containers of %s from %s", dev, src)
        return src

    def leave(self, dev, timeout=(0.5, 8)):
        """Ask the device's agent to leave the swarm (a Leader hands the lock over first)."""
        try:
            r = self.http.post(self.cfg.device(dev).agent + "/leave", json={}, timeout=timeout)
            return r.json()
        except (requests.RequestException, ValueError) as e:
            return {"ok": False, "error": f"agent not reachable ({e.__class__.__name__})"}

    def remove(self, dev, step=lambda text: None):
        """Leave the swarm if possible, then delete the device's containers and its data."""
        self.require()
        parts = self.parts(dev)
        ans = None
        if (parts["agent"] or {}).get("State") == "running":
            step("Leaving the swarm")
            ans = self.leave(dev)
            if ans.get("ok"):
                time.sleep(2)  # the reconciler retires the device's paths first; the map shows it happen
        step("Deleting containers")
        for p in reversed(PARTS):
            c = parts[p]
            if c:
                if c["State"] == "paused":
                    self.docker.post(c["Id"], "unpause")
                self.docker.call("DELETE", f"/containers/{c['Id']}?force=1&v=1", timeout=40)
        if self.cfg.listed(dev):  # its named volume (dev1-dev5): a device added again starts empty
            vol = f"{self.docker.project}_{dev}-db"
            try:
                self.docker.call("DELETE", f"/volumes/{vol}", timeout=20, ok=(204, 404))
            except DockerError as e:
                log.warning("volume %s: %s", vol, e)
        return ans

    def wait_healthy(self, cid, limit=120):
        t0 = time.monotonic()
        while time.monotonic() - t0 < limit:
            st = self.docker.inspect(cid)["State"]
            if st.get("Running") and not st.get("Paused") and (st.get("Health") or {}).get("Status", "healthy") == "healthy":
                return
            time.sleep(0.5)
        raise DockerError(f"container {cid[:12]} not healthy after {limit} s")
