"""Configuration of the Context Source Registry: environment variables only (README.md, "Configuration").

The entity classes are the propagation matrix of the broker layer. Every NGSI-LD entity type
the swarm shares belongs to exactly one class, and the class decides how it travels:

  SWARM   written at the Leader's DDM, copied to the DDM of every member
  DEVICE  written at the NDS of the device it describes, copied to the DDMs of the Leader
          and the Replica (two copies, whatever the size of the swarm)

A type in neither list stays on the broker it was written to. Every CSR of a swarm must be given
the same lists: a Leader change must not change the plan.
"""

import os


def _list(name, default):
    items = [t.strip() for t in os.environ.get(name, "").split(",") if t.strip()]
    return items or list(default)


def _num(name, default):
    v = float(os.environ.get(name) or default)
    return int(v) if v.is_integer() else v


# SwarmProbe and DeviceProbe are written by the demo's latency probe (swarmctl probe) only.
SWARM_TYPES = _list("CSR_SWARM_TYPES", ["SwarmContext", "SwarmMembership", "GameResult", "Model", "Submodel", "SwarmProbe"])
DEVICE_TYPES = _list("CSR_DEVICE_TYPES", ["Device", "DeviceKPI", "NodeBid", "WorkloadStatus", "DeviceProbe"])

ORIGIN_ATTR = os.environ.get("CSR_ORIGIN_ATTR") or "issuedBy"   # swarm records carry <attr> = the device that wrote them

RECONCILE_PERIOD_S = _num("CSR_RECONCILE_PERIOD_S", 5)   # anti-entropy: a pass at least this often while active
RETIRE_GRACE_S = _num("CSR_RETIRE_GRACE_S", 7)           # > the ~5 s Orion-LD keeps a notification / forwarded request waiting
MAX_LEASE_S = _num("CSR_MAX_LEASE_S", 30)                # a longer leaseS is cut down to this
FORMER_TTL_S = _num("CSR_FORMER_TTL_S", 3600)            # how long the brokers of a device that left are still cleaned up

PORT = int(os.environ.get("CSR_PORT") or 8220)
