"""Demo configuration: the address book, the timing knobs and the entity classes.

The entity classes are the propagation matrix of the broker layer. Every NGSI-LD
entity type used in the swarm belongs to exactly one class, and the class decides
where it is written and how it travels:

  SWARM   written at the Leader's DDM, copied to the DDM of every member
  DEVICE  written at the NDS of the device it describes, copied to the DDMs of
          the Leader and the Replica (two copies, growing linearly with the swarm)
  LOCAL   written at the NDS of the device and never federated

Readers find what is not held locally through read-only context source
registrations. Both are kept by the Context Source Registry (the csr component), which is
where the SWARM and DEVICE lists are configured (CSR_SWARM_TYPES, CSR_DEVICE_TYPES).
"""

import json
import os
import re
from dataclasses import dataclass

from cognets_csr.settings import DEVICE_TYPES, SWARM_TYPES  # noqa: F401 - the entity classes the CSR federates

LOCAL_TYPES = ["LockState"]

SWARM_CONTEXT_ID = "urn:ngsi-ld:SwarmContext:cognets"
GAME_RESULT_ID = "urn:ngsi-ld:GameResult:cognets"


def _f(name, default):
    return float(os.environ.get(name, default))


KPI_PERIOD_S = _f("KPI_PERIOD_S", 1)              # NDMo: how often a device publishes its KPIs (also its life-sign)
ROUND_PERIOD_S = _f("ROUND_PERIOD_S", 4)          # SGA: game round period on the Leader
LEASE_TIMEOUT_S = _f("LEASE_TIMEOUT_S", 4)        # mock lock: holder steps down / Replica takes over after this
STALE_AFTER_S = _f("STALE_AFTER_S", 3)            # DRM: a member whose last KPI copy is older is "stale"
EVICT_AFTER_S = _f("EVICT_AFTER_S", 5)            # DRM: ... and older than this is "left" (evicted)
CSR_PUSH_PERIOD_S = _f("CSR_PUSH_PERIOD_S", 1)    # lock: how often a device tells its CSR the swarm state (and renews its lease)


@dataclass(frozen=True)
class Device:
    id: str
    nds: str
    ddm: str
    agent: str
    csr: str


DEVICE_ID = re.compile(r"^dev([1-9][0-9]?)$")    # dev1 ... dev99


def device_number(dev_id):
    m = DEVICE_ID.match(dev_id or "")
    return int(m.group(1)) if m else 10**6


class Config:
    """The address book: the devices listed in swarm.json, plus any devN reached by naming convention.

    The listed devices are the ones a new device is told about at installation (it needs at least one
    living member to join through). Devices added at run time (the web console can add any number) are
    not listed: their addresses follow `deviceTemplate`, i.e. the Docker DNS names of their containers.
    """

    def __init__(self, path=None):
        path = path or os.environ.get("SWARM_CONFIG", "/config/swarm.json")
        with open(path) as fh:
            raw = json.load(fh)
        self.context_url = raw["contextUrl"]
        self.laptop_broker = raw["laptopBroker"]
        self.devices = [Device(d["id"], d["nds"], d["ddm"], d["agent"], d["csr"]) for d in raw["devices"]]
        self._by_id = {d.id: d for d in self.devices}
        self.template = raw.get("deviceTemplate")

    def device(self, dev_id):
        if dev_id in self._by_id:
            return self._by_id[dev_id]
        if self.template and DEVICE_ID.match(dev_id or ""):
            return Device(dev_id, **{k: v.format(id=dev_id) for k, v in self.template.items()})
        raise KeyError(dev_id)

    def has(self, dev_id):
        return dev_id in self._by_id or bool(self.template and DEVICE_ID.match(dev_id or ""))

    def listed(self, dev_id):
        return dev_id in self._by_id

    def device_ids(self, extra=()):
        """Listed devices plus `extra` (e.g. the current members), in device-number order."""
        ids = {d.id for d in self.devices} | {e for e in extra if self.has(e)}
        return sorted(ids, key=device_number)

    def broker_url(self, broker_name):
        """'dev1-nds' -> URL, 'laptop-broker' -> URL."""
        if broker_name == "laptop-broker":
            return self.laptop_broker
        dev_id, kind = broker_name.rsplit("-", 1)
        return getattr(self.device(dev_id), kind)

    def all_broker_names(self, extra=()):
        names = []
        for d in self.device_ids(extra):
            names += [f"{d}-nds", f"{d}-ddm"]
        return names + ["laptop-broker"]
