"""The demo's side of the Context Source Registry (CSR).

The federation logic itself - plan, reconcile, backfill, two-phase retirement - is the CSR component
(../../csr, package cognets_csr), which runs in its own container on every device: devN-csr. Nothing
in the demo reconciles any more.

What is left here is the glue between the demo's address book and the component:

  swarm_state()      the body a block PUTs to its device's CSR (agent.py does, once a second)
  desired_plan()     the plan for a membership, computed with the component's own code, for the
                     tools that compare the brokers with it (swarmctl verify, the console, scenarios)
  managed_objects()  what every broker of the address book holds under the managed prefixes
"""

from cognets_csr import federation as csr
from cognets_csr.federation import (REG_PREFIX, RETIRE_GRACE_S, SUB_PREFIX, active,  # noqa: F401 - used by the tools
                                    is_retired, retired_age_s)


def swarm_state(cfg, members, leader, replica, era=0, lease_s=0):
    """The swarm state as the CSR takes it (PUT /csr/v1/swarm).

    The broker addresses come from the demo's address book. A real DRM has them from the device's
    enrolment (the Device record carries them too, in `brokers`).
    """
    devs = [cfg.device(m) for m in members if cfg.has(m)]
    return {"era": era, "leader": leader, "replica": replica, "leaseS": lease_s,
            "members": [{"id": d.id, "nds": d.nds, "ddm": d.ddm} for d in devs],
            "observers": [{"id": "laptop-broker", "url": cfg.laptop_broker}]}


def desired_plan(cfg, members, leader, replica):
    return csr.desired_plan(csr.Swarm.from_json(swarm_state(cfg, members, leader, replica)))


def managed_objects(cfg, timeout=(0.5, 1.5), extra=()):
    """What every broker currently holds under the managed prefixes, retired ones included (for swarmctl)."""
    brokers = {name: cfg.broker_url(name) for name in cfg.all_broker_names(extra=extra)}
    return csr.managed_objects(brokers, cfg.context_url, timeout)
