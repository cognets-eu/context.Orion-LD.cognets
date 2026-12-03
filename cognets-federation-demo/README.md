# CogNets broker federation demo

A self-contained Docker Compose setup that runs the **broker layer** of the CogNets swarm architecture: an
**NDS** and a **DDM** Orion-LD broker on every Full device, the **CSR** (Context Source Registry) that federates
them, and the **copies** that keep swarm and device records available when devices fail. The CSR is a component of
its own, in its own container (`csr/`, see [csr/README.md](csr/README.md)). All other non-broker blocks are
replaced by small mocks, so the broker layer can be exercised, measured and tested now, before
the real components are integrated.

Everything below was run and verified with the official `fiware/orion-ld:1.12.0` image on 6 November 2026,
the web console (§3) on 9 November 2026. `scripts/demo.sh` runs every scenario end to end (interactively, or
with `--auto` straight through). Every automated check passes, and no swarm container crashes (checked through
Docker's restart counts).

On 2 December 2026 the CSR was moved out of the mock agent into a component of its own, and the automated checks
were run again: `scripts/demo.sh --auto` (all twelve steps, `verify` 11/11 after each change, the ten findings
reproduced), every scenario of §3.4, and the component's own tests and stand-alone example
([csr/README.md](csr/README.md), section 7). All pass, and no swarm container was restarted by Docker. The
measured values in the tables are still those of November; §3.4 says where the December runs differ. The web
console was loaded once against the running swarm: the map, the header counts and a device's panel (which now
lists the CSR container and whether it is active) are right, and the page reports no script error. Its buttons
were not clicked through again; the scenarios and device actions behind them were run from `swarmctl`.

For presenting, the **web console** at http://localhost:8090 draws the federation live (every copy is a moving
dot, every registration a dashed line) and puts the controls behind buttons: switch devices off, cut them off,
add any number of devices or remove any of them, hand over the lock or force an election, deploy a service, query
any broker, and run **scenarios** that play a failure or a change end to end and check that the federation holds.

- [1. What this demonstrates](#1-what-this-demonstrates)
- [2. Quick start](#2-quick-start)
- [3. Web console](#3-web-console)
- [4. What runs](#4-what-runs)
- [5. The federation model](#5-the-federation-model)
- [6. Guided demo](#6-guided-demo)
- [7. Measured results](#7-measured-results)
- [8. Orion-LD findings](#8-orion-ld-findings)
- [9. Broker configuration and versions](#9-broker-configuration-and-versions)
- [10. swarmctl reference](#10-swarmctl-reference)
- [11. Moving to the real integration](#11-moving-to-the-real-integration)
- [12. Limitations](#12-limitations)
- [13. Troubleshooting](#13-troubleshooting)
- [14. Files](#14-files)

---

## 1. What this demonstrates

The revised architecture replaces D4.1's single central DDM with a swarm in which **any Full device can hold
the coordination roles** (Leader, Replica), and every Full device runs two Orion-LD brokers:

| Broker | Holds |
|---|---|
| **NDS** (Node Device Storage) | the device's own records: Device, DeviceKPI, its bids, its results |
| **DDM** (Distributed Data Manager) | copies of the swarm records (on every device), plus copies of every device's records (on the Leader and the Replica) |

The **CSR** (Context Source Registry) is the component that keeps those brokers federated. It runs in its own
container on every Full device (`devN-csr`, port 8220) and only the one on the Leader's device acts. What it
maintains is stored in the brokers themselves: NGSI-LD **context source registrations**, so that each broker can
find records it does not hold itself, and the copy subscriptions. The other blocks reach it through one HTTP call
([csr/README.md](csr/README.md)).

This demo shows, on real Orion-LD brokers:

- **Copies** of swarm and device records, carried by Orion-LD itself (subscriptions → `/ngsi-ld/ex/v1/notify`), with
  no application code in the data path.
- **Federated reads** through read-only registrations (n(n−1) between the DDMs, plus local and laptop ones).
- **Local writes only**: nothing is ever written through a registration.
- The **lifecycle** of all of the above, kept in step by one idempotent reconciler (the CSR): founding, a device joining,
  a device cut off without warning, Leader failover, an old Leader coming back, a planned hand-over.
- **Fault behaviour and numbers**, plus **12 Orion-LD findings** made along the way, 10 of them with automated
  reproducers. One of them (F-N) is a broker crash that the demo's design now works around.

### Real vs mocked

| Part | In this demo | Notes |
|---|---|---|
| Orion-LD brokers (NDS, DDM, laptop), MongoDB, `@context` hosting | **real** | official image, configured as in §9 |
| CSR: registrations, copy subscriptions, backfill, clean-up | **real component** (`csr/`, containers `devN-csr`) | built from its own image, driven only through its HTTP API, §11 |
| Entity classes (who writes what where, how it travels) | **real design** (`config.py`) | §5.2 |
| NDR, NDMo, NGA, NWO/NCE, DSM, SGA rounds, DRM membership | mock (`agent.py`) | follow the block contract in §5.6; the lock/DRM mock tells the CSR the swarm state |
| Paxos role lock between SGAs | **toy** majority lease over HTTP | no safety guarantees; only there to move the roles |
| Model Store, hosting part for small devices, Keycloak/identity, dashboard | not included | out of the broker layer's scope |

---

## 2. Quick start

Requirements: Docker with Compose v2, about 4 GB of free memory (5 GB with all five devices), and free host
ports 8090, 10026, 11026–15027, 11080–15080 and 11220–15220. No Python is needed on the host. On Apple Silicon the Orion-LD image (amd64 only) runs under
emulation; it works, it is just slower to start.

```bash
cd cognets-federation-demo
docker compose up -d --build --wait
open http://localhost:8090
```

1. `docker compose up -d --build --wait` starts the 3 Full devices, the laptop broker and the web console
   (about 30 s).
2. In the console, **Found swarm** founds the swarm: the federation and the copies appear. From a terminal, the
   same is `./swarmctl found --leader dev1 --replica dev2`.
3. The console is the live view (§3). In a terminal, `./swarmctl watch` shows the same state as text; Ctrl-C to
   leave.

Then, any of:

```bash
./swarmctl verify
scripts/demo.sh
scripts/demo.sh --auto
docker compose --profile join down -v --remove-orphans
```

- `./swarmctl verify` runs the automated checks of the broker layer.
- `scripts/demo.sh` is the guided walkthrough of every scenario (§6); it restarts the stack from scratch itself.
- `scripts/demo.sh --auto` runs the same walkthrough without pauses.
- `docker compose --profile join down -v --remove-orphans` stops and deletes everything, including the devices
  added from the web console.

The code blocks in this README contain no inline `#` comments, because interactive zsh (the macOS default
shell) does not treat `#` as a comment unless `setopt interactivecomments` is set.

Logs: `docker compose logs -f dev1-agent` (all agent and broker times are UTC).

---

## 3. Web console

`docker compose up` also starts a web console at **http://localhost:8090**. It draws the broker layer live and
puts the controls of `swarmctl` and `scripts/device.sh` behind buttons, so the federation can be shown to
people rather than described. It talks only to its own backend, which reads the same agents and brokers as
`swarmctl watch`.

### 3.1 Reading the map

| On the map | Means |
|---|---|
| a column | one Full device with its DDM (upper box) and NDS (lower box); columns come and go with the devices |
| the dashed column with **+** | adds a device (up to `MAX_DEVICES`, 10 by default; at the limit it says so) |
| the box on top | the laptop broker (Terminal device) |
| solid line | a copy subscription; **a dot is one notification**, drawn when the subscription's `timesSent` counter moves; click it for the subscription itself |
| dashed line | a registration (read path); the arrow points at the broker that is read; click it for the registration itself |
| amber / blue | swarm records / device records: copies, registrations and the bar in each box use the same colours |
| grey dotted line | an object being retired (neutralised, deleted 7 s later: F-N) |
| red dotted line | in the plan but not created yet; the reconciler creates it on its next pass |
| red badge on a box | Docker restarted that broker after a crash (F-N) |
| red dashed column | the device is cut off (its containers are frozen) |
| hatched column | the device is switched off |

The header compares the registrations and copy subscriptions in service with the plan for the current
membership (click either count to list them), and counts crashes of swarm containers. Hover a line for what it is
and its counters; click it to open it (§3.2). With more than
six devices the n(n−1) read paths between DDMs would hide everything else, so they are drawn only for the
selected device; the legend says so.

### 3.2 What you can do

| Where | Action | Same as |
|---|---|---|
| header | **Found swarm** (before founding), **Deploy service**, **Run scenario** (§3.4) | `swarmctl found`, `swarmctl deploy`, `./swarmctl scenario run` |
| the **+** column after the devices | **Add device**: creates the lowest free devN and switches it on; greyed out at the limit | `docker compose --profile join up -d --wait dev4-agent` (for dev4 and dev5) |
| a device (click its column) | **Switch off** / **Switch on**, **Cut off** / **Restore**, **Make leader**, **Step down** (on the Leader), **Remove** | `scripts/device.sh stop`, `start`, `cut`, `restore`; `swarmctl elect`, `swarmctl resign`; `swarmctl leave` and deleting the containers |
| a broker (click its box) | **Run query** for **Entities**, federated or with `local=true`: the table shows, for every entity, whether the broker holds it or which DDMs it came from. Or list its **Subscriptions** or **Registrations**: everything the broker holds, the blocks' own subscriptions included, as it returns them | `swarmctl query`; `GET /ngsi-ld/v1/subscriptions`, `/csourceRegistrations` |
| a line (click it) | opens the copy subscription or registration behind it, fetched from the broker that holds it (again every 3 s while selected). The fields that make it a copy (`notification.endpoint` → `/ex/v1/notify`, `q`, `timesSent`) or a read path (`endpoint`, `mode`, `operations`, `localOnly`, `hostAlias`) are tinted and explained; **Copy as curl** repeats the request from a terminal; a registration also offers a federated query that goes through it | `curl` on the broker's host port |
| the **Subscriptions & registrations** tab | every copy subscription and registration of the swarm: where it lives, its other end, the records, how data moves, live counters; filter by kind or text; counts compared with the plan, n + n(n−1) + n and (n−1) + 2n. A row selects its line on the map | `swarmctl federation` |
| the bar under the map | **Run checks**, **Measure latency**, **Reproduce findings**; **Stop** while something runs; **Expand** makes the panel taller | `swarmctl verify`, `probe`, `findings` |

The ways a device can go, and what the swarm does:

| Action | What happens to the device | What the swarm does |
|---|---|---|
| **Cut off** | containers frozen: peers connect, nothing answers (a network failure) | reads wait for it (5 s, F-B) until the Leader evicts it after ~5 s; its paths are retired |
| **Switch off** | containers stopped (a clean loss) | evicted after ~5 s; connections fail at once, so reads never wait |
| **Remove** | leaves the swarm on purpose, then its containers and data are deleted | the Leader's DRM drops it at once and the reconciler retires its paths, no eviction delay; a Leader hands the lock over first |
| **Step down** (Leader) | gives up the lock without naming a successor | the members elect a new Leader (mock rule: the Replica stands first) |
| **Make leader** | receives the lock in a planned hand-over | the lock moves in a few ms, the federation is re-pointed |

Found, deploy, hand-over, step down, the three checks and the scenarios run `swarmctl` or the scenario runner
themselves; the output appears in the **Console** tab, word for word as in a terminal. The **Events** tab merges the agents' own events with what Docker and the
console see. A federated query also animates its read paths: a ring travels to every registered source and back.

A presentation that follows §6 without a terminal: Found swarm, query `Device` on the laptop broker, Deploy
service, cut off a participant (eviction after ~5 s, paths retired), restore it, cut off the Leader (takeover
after 4–6 s), restore it, Step down, Make leader on a third device, Add device a few times, Remove one, Run
checks. Or let **Run scenario → Everything** do it while you talk over the map.

### 3.3 How it works, and the Docker socket

The `ui` service runs `sim/cognets_sim/ui.py` (backend) and serves `ui/` (the page). The backend polls every
agent and broker about once a second. Devices are switched off and on, cut off, restored, created and removed
through the Docker Engine API (`sim/cognets_sim/devices.py`).

**Adding a device** creates its five containers by copying the settings of an existing device and renaming them;
then it is switched on and its NDR joins through the Leader. Devices outside the address book (dev6 and up) are
reached by naming convention (`deviceTemplate` in `config/swarm.json`, i.e. the Docker DNS names), so the
agents, the reconciler and `swarmctl` know them as soon as they join. dev4 and dev5 are also Compose services:
they keep their named volume and host ports 14xxx/15xxx, and Compose recreates them if you start them from the
command line. dev6–dev9 get host ports 16xxx–19xxx (NDS `1N026`, DDM `1N027`, agent `1N080`, CSR `1N220`), dev10 and up none (the console and `swarmctl` talk to them
inside the Docker network). Devices beyond dev5 are Compose orphans: `down --remove-orphans` removes them. They
keep their MongoDB data on tmpfs, so a dev6 that is switched off comes back with empty brokers, and the
federation refills it (its own NDS from its agent, its DDM by backfill). **Remove** deletes the containers and
the device's data, so a device added again under the same name starts empty. Each device costs about 170 MB of memory (its CSR about 25 MB of that); `MAX_DEVICES` (default 10) caps how many exist at a time.

The Docker socket is mounted into the `ui` container, which therefore controls Docker on this machine. The port
is published on 127.0.0.1 only; do not publish it further. The API also refuses requests that do not come from a
page on `localhost` (cross-site requests, DNS rebinding); if you reach the console through another host name,
for example a tunnel, list it in `UI_ALLOWED_HOSTS`. Set `UI_PORT` to use another port, and
`DOCKER_SOCKET` if the socket is elsewhere (rootless Docker). Without the socket the console still shows
everything and runs queries and checks; only the device controls are disabled.

The fonts come from Google Fonts; offline, the page falls back to system fonts. The page follows the system's
light or dark mode.

### 3.4 Scenarios

**Run scenario** (or `./swarmctl scenario run NAME` in a terminal) plays a failure or a change on the live swarm,
measures it, and checks that the federation holds. Every scenario:

1. acts through Docker or the agents' lock API, like the buttons;
2. measures how long the swarm takes to elect a Leader, evict or admit a device, and how long the federation
   takes to **settle**: every broker holds exactly the planned registrations and copy subscriptions, every copy
   delivers (none in status `failed`), every member agrees on era, Leader and membership, and the Leader's CSR
   reports that state as applied (`applied` in its status, which includes the backfill);
3. checks that the records stay readable through the laptop broker;
4. brings back what it cut off or switched off, and ends with the checks of `swarmctl verify`.

The last line is `RESULT PASS …` or `RESULT FAIL …`. **Stop** interrupts a scenario and still brings back the
devices it touched.

| Scenario | What it does | Measured on this Mac |
|---|---|---|
| `participant-failure` | cuts off a member that is neither Leader nor Replica, then restores it | one read waits 5 s (F-B); evicted and settled after 5–6.5 s; reads back to ~5 ms |
| `replica-failure` | cuts off the Replica | new Replica after ~6.6 s; settled after ~8 s |
| `leader-failure` | cuts off the Leader | the Replica takes over after 5–6 s; settled after ~17 s (the new Leader waits out an eviction grace); the old Leader's records stay readable |
| `leader-off` | the same with the Leader switched off | takeover after ~9 s (stopping the containers takes part of it); settled after ~17 s; no 5 s waits on reads |
| `forced-election` | the Leader steps down without naming a successor | new Leader elected in ~1 s; settled ~1 s later |
| `handover` | the lock moves to a chosen or random member | ~0.02 s; settled ~1 s later |
| `double-failure` | cuts off Leader and Replica together; adds devices first so that 5 or more members leave a majority | a third member takes over after 9–10 s; settled after ~20 s; see below for the two lost devices' records |
| `scale-out` | adds N devices at once (default 2) | 2–3 devices joined and settled in ~8 s; plan checked against n + n(n−1) + n and (n−1) + 2n |
| `scale-in` | N members (never the Leader) leave and are deleted, one by one | each one gone and settled in ~2.7 s |
| `leader-leaves` | the Leader hands over, leaves and is deleted | settled ~2.8 s after the request |
| `rolling-restart` | every member switched off and on, one at a time, the Leader last | each device back and settled 8–14 s after it is switched on; 23/23 checks with 7 devices |
| `full` | member, Replica and Leader failure, forced election, hand-over, 2 added, Leader and Replica lost together, 2 removed | about 8 minutes; 8/8 scenarios passed on 9 November 2026 (8 to 10 devices) |

**Run again on 2 December 2026, after the CSR became a component of its own** (3 devices, 5 during `full`):
every scenario of the table passes: `full` 8/8 in about 2 minutes, and `leader-off`, `rolling-restart` (11/11
checks with 3 devices) and `leader-leaves` on their own. The values of the table are from November. What differs
now: the federation is reported as settled 1–3 s later after a cut (a member: 8–9 s, the Replica: 9–11 s), and 2
added devices settle in 11–12 s. Two things changed that probably explain it: *settled* is stricter than it was
(agreement on the membership, and the CSR's `applied`), and a device now starts a fifth container, whose health
check its agent waits for. Takeover, eviction, hand-over and removal times are within the ranges of the table.

The double failure shows the limit of the copy rule (§5.2) rather than a fault: device records have two current
copies, on the Leader and Replica DDMs, so losing both at once loses the current records of those two devices
until they come back. Whether anything is still readable depends on history: a DDM that was Leader or Replica in an
earlier era keeps its old copies, because deletions are not copied (F-D), so the laptop may still read the two
devices' records, but stale (the scenario prints how old their last life-sign is). Swarm records survive on every
member.

---

## 4. What runs

```mermaid
flowchart LR
  subgraph D1["Full device dev1 - Leader"]
    A1["agent (mocks)"]
    C1["dev1-csr (active)"]
    N1[("dev1-nds")]
    M1[("dev1-ddm")]
  end
  subgraph D2["Full device dev2 - Replica"]
    A2["agent (mocks)"]
    C2["dev2-csr (passive)"]
    N2[("dev2-nds")]
    M2[("dev2-ddm")]
  end
  subgraph D3["Full device dev3 - participant"]
    A3["agent (mocks)"]
    C3["dev3-csr (passive)"]
    N3[("dev3-nds")]
    M3[("dev3-ddm")]
  end
  L[("laptop-broker<br/>(Terminal device)")]

  N1 -- device copy --> M1
  N2 -- device copy --> M1
  N3 -- device copy --> M1
  N3 -- device copy --> M2
  M1 == swarm copy ==> M2
  M1 == swarm copy ==> M3
  M3 -. CSR mesh .-> M1
  M3 -. CSR mesh .-> M2
  N3 -. CSR local .-> M3
  L -. CSR laptop .-> M1
  L -. CSR laptop .-> M2
  L -. CSR laptop .-> M3
  A1 <-. "lock (HTTP, not NGSI-LD)" .-> A2
  A1 -- "swarm state + lease" --> C1
  A2 -- "swarm state" --> C2
  A3 -- "swarm state" --> C3
```

Every arrow between brokers is created and maintained by the CSR of the Leader's device (`dev1-csr` here), which
calls the NGSI-LD API of every broker. The CSRs of the other devices are passive.

Only some of the arrows are drawn: every NDS copies to both the Leader and the Replica DDM, and every DDM
registers every other DDM. Two more devices, `dev4` and `dev5`, are defined under the `join` profile: start one
with `docker compose --profile join up -d --wait dev4-agent`, or with **Add device** in the web console, which can
also add dev6 and up (§3.3).

| Service | Role | Host port |
|---|---|---|
| `devN-mongo` | MongoDB 4.4 of device N (databases `nds` and `ddm`) | - |
| `devN-nds` | Orion-LD, the device's own records (`-brokerId devN-nds`) | `1N026` |
| `devN-ddm` | Orion-LD, the copies (`-brokerId devN-ddm`) | `1N027` |
| `devN-csr` | the Context Source Registry of device N (`csr/`): reconciles the federation while device N leads | `1N220` (`/csr/v1/status`) |
| `devN-agent` | mocks of the device's other blocks, and the Leader duties; tells `devN-csr` the swarm state | `1N080` (`/state`) |
| `laptop-broker` (+ `laptop-mongo`) | Terminal device: reads the swarm through federation only | `10026` |
| `context` | nginx serving `context/cognets-v1.jsonld` at `http://context/cognets-v1.jsonld` | - |
| `testpeer` | a blackhole (`:1026`, never answers) and a notification counter (`:8080`) for the findings | - |
| `findings-broker` | an Orion-LD started with `-noNotifyFalseUpdate`, only for finding F-H | - |
| `ui` | the web console (§3); has the Docker socket | `8090`, on 127.0.0.1 only |
| `swarmctl` | the operator CLI, run on demand through `./swarmctl` | - |

Any broker can be queried from the host, for example:

```bash
curl -s localhost:10026/ngsi-ld/v1/entities?type=Device \
  -H 'Link: <http://context/cognets-v1.jsonld>; rel="http://www.w3.org/ns/json-ld#context"; type="application/ld+json"'
```

---

## 5. The federation model

### 5.1 Three mechanisms, one per job

| Job | Mechanism | Orion-LD feature | Arrows (D4.1 letters) |
|---|---|---|---|
| **Copies**: durability, local reads on the hot path | subscription on the source broker whose endpoint is the target broker's `/ngsi-ld/ex/v1/notify` | `/ex/v1/notify` turns a Notification into a batch upsert of its `data` (Orion-LD extension, not NGSI-LD) | M5, 8 (swarm records); P3, M12, M13 (device records) |
| **Federated reads**: discovery, anything not held locally | context source registration: `mode: inclusive`, `operations: ["retrieveOps"]`, `management.localOnly: true`, `hostAlias` = target's `-brokerId` | distributed operations (`-distributed`, `-wip entityMaps`) | the CSR |
| **Writes** | always to the writer's own broker | - | P2, M4, M10, R2 |

The working rule: **the hot path reads local copies** (`local=true`). Federation serves the dashboard,
discovery and cross-device reads, and nothing time-critical depends on a forwarded request. This matters
because a forwarded request to a hung peer costs 5 s (§8, F-B).

### 5.2 Entity classes (the propagation matrix)

Every entity type belongs to exactly one class (`sim/cognets_sim/config.py`):

| Class | Types | Written at | Copied to | Read elsewhere via |
|---|---|---|---|---|
| **SWARM** | SwarmContext, SwarmMembership, GameResult, Model, Submodel, SwarmProbe | the Leader's DDM, with `issuedBy` = Leader | the DDM of every member | local copy; NDS → own DDM registration |
| **DEVICE** | Device, DeviceKPI, NodeBid, WorkloadStatus, DeviceProbe | the NDS of the device itself | the DDMs of the Leader and the Replica | DDM ↔ DDM mesh, laptop registrations |
| **LOCAL** | LockState | the NDS of the device itself | nowhere | - |

Device records therefore exist **three times** (source NDS plus two copies) whatever the size of the swarm. A
device that fails cannot take its data with it, and copies grow linearly with the swarm.

### 5.3 What every broker holds

For `n` members, the reconciler maintains:

| Object | Where | Count |
|---|---|---|
| CSR *local*: NDS → own DDM, SWARM types | every NDS | n |
| CSR *mesh*: DDM → every other DDM, DEVICE types | every DDM | n(n−1) |
| CSR *laptop*: laptop broker → every DDM, all types | laptop broker | n |
| swarm copy: Leader DDM → every other DDM | Leader DDM | n−1 |
| device copy: NDS → Leader DDM, Replica DDM | every NDS | 2n |

That is **12 registrations and 8 copy subscriptions at n = 3, and 20 and 11 at n = 4**. `swarmctl status`
prints the formula next to the actual totals, and `swarmctl verify` checks every broker against the plan.

Registrations are static with respect to elections: a Leader change moves only the copy subscriptions.
Registrations change only when a device joins or is evicted.

### 5.4 Payloads

A CSR registration (`dev1-ddm` reads `dev2-ddm`):

```json
{
  "id": "urn:ngsi-ld:ContextSourceRegistration:cognets:csr:dev1-ddm:dev2-ddm",
  "type": "ContextSourceRegistration",
  "information": [{ "entities": [{ "type": "Device" }, { "type": "DeviceKPI" }, { "type": "NodeBid" },
                                 { "type": "WorkloadStatus" }, { "type": "DeviceProbe" }] }],
  "endpoint": "http://dev2-ddm:1026",
  "mode": "inclusive",
  "operations": ["retrieveOps"],
  "hostAlias": "dev2-ddm",
  "management": { "localOnly": true, "timeout": 1000, "cooldown": 10000 }
}
```

`localOnly` makes the source answer from its own data, so a full mesh never cascades. `hostAlias` must equal the
source's `-brokerId` for loop detection through the `Via` header. `timeout` and `cooldown` are what NGSI-LD
foresees for failing sources; Orion-LD 1.12.0 accepts them but does not apply them (F-B).

A swarm copy (on the Leader's DDM):

```json
{
  "id": "urn:ngsi-ld:Subscription:cognets:copy:swarm:dev1-ddm:dev2-ddm",
  "type": "Subscription",
  "entities": [{ "type": "SwarmContext" }, { "type": "SwarmMembership" }, { "type": "GameResult" },
               { "type": "Model" }, { "type": "Submodel" }, { "type": "SwarmProbe" }],
  "q": "issuedBy==%22dev1%22",
  "notification": { "endpoint": { "uri": "http://dev2-ddm:1026/ngsi-ld/ex/v1/notify",
                                  "accept": "application/json" } }
}
```

- **No `attributes` list.** The whole entity travels, so attributes added later are copied too (a fixed list drops them).
- **`q` on `issuedBy` is echo suppression.** A DDM only forwards what its own device issued, so copies cannot bounce between an old and
  a new Leader while the old one's subscriptions are not yet cleaned up. The quotes must be written as `%22` (F-I).
- **Device copies** look the same, without `q`, from each NDS to the Leader and the Replica DDM.

### 5.5 Lifecycle: the reconciler

The reconciler is the CSR component (`csr/cognets_csr/federation.py`). On every device, the block that holds the
lock tells the CSR of that device the swarm state: era, Leader, Replica, the members with the addresses of their
brokers, and for how long the device may still act as Leader (`PUT /csr/v1/swarm`, once a second in this demo).
Only the CSR whose own device is the Leader, with a lease that has not run out, does anything; a Leader that was
frozen finds its lease lapsed when it wakes up. Each pass of that CSR:

1. **Plan.** Compute the desired registrations and copy subscriptions (§5.3) from membership and roles.
   Ids are deterministic (`…:csr:<from>:<to>`, `…:copy:<kind>:<from>:<to>`).
2. **Apply.** On every broker of the swarm state (the members' NDS and DDM, plus the laptop), list the objects
   under the managed prefixes, delete what is not in the plan and create what is missing. Brokers that do not
   answer are skipped and fixed on a later pass. Brokers of devices that left or were evicted are emptied when
   they come back: a CSR remembers the brokers it has seen leave the swarm state.
3. **Backfill.** A new copy subscription only delivers future changes, so every new copy target is filled
   through the same `/ex/v1/notify` path:
   - swarm copy: everything the Leader's DDM holds;
   - device copy: first the other holders' copies (the only place where records of a lost device survive),
     then the source NDS (authoritative, so it is written last and wins).

   A backfill that cannot be done at once, because the target does not answer or a read fails, stays owed and
   is done by a later pass (`pendingBackfill` in the CSR's status).
4. **When it runs.** On every change of the swarm state it is given, and every `CSR_RECONCILE_PERIOD_S` (5 s) as
   anti-entropy.

**Membership** comes from the life-signs copied into the Leader's DDM: each NDMo writes `DeviceKPI` every
second, so a member is *stale* after 3 s without one and *left* (evicted) after 5 s. The safeguards:

- a grace period after a takeover;
- a grace period after a (re)join;
- a **mass-expiry guard**: it never evicts more than half the swarm at once, which protects against a broken
  copy path on the Leader.

**Eviction removes the registrations and copies that point at the device.** Registrations are never renewed,
but they must be removed: neither `expiresAt` nor per-registration timeouts help on 1.12.0 (F-B, F-C), so a
stale registration costs every federated read 5 s.

**Removal is a two-phase retirement, never an immediate DELETE.** The objects pointing at an evicted, frozen
device always have notifications or forwarded requests waiting on it. Deleting a subscription in that state
crashes Orion-LD 1.12.0, and so can deleting a registration (finding F-N). So the reconciler:

1. **Neutralises** the object with a PATCH: a subscription gets `isActive: false`, and a registration's types
   are replaced by a placeholder type nothing asks for. No new notification or forward uses it from that moment,
   so federated reads are fast again immediately. The object stays in Orion-LD's cache.
2. **Deletes** it on a later pass, at least 7 s later, once every in-flight request has hit Orion-LD's 5 s limit.

The retirement time is written into the object's `description` (`RETIRED <time> | …`), so the reconciler stays
stateless and the CSR of a new Leader can finish a retirement its predecessor started. If the object is needed again
before it is deleted (a device rejoining quickly), it is revived in place and its target backfilled.
`swarmctl status` and `federation` show objects being retired separately from those in service.

### 5.6 The contract for blocks that use the brokers

What the mocks do, and what the real blocks must do for this model to hold:

1. **Write only to the brokers of your own device**, never to a remote broker and never through a registration.
2. **Swarm records carry `issuedBy`** = the writing device (the Leader). It is the echo-suppression key.
3. **Read with `local=true` on the hot path**, and **subscribe to your own device's brokers** to be told about
   changes (as in M6: the NWO is notified by its own DDM).
4. **Do not delete replicated records**; retire them with a status (`status: left`). Deletions are not copied (F-D).
5. **Do not reuse keep-alive connections for writes** (send `Connection: close`). Otherwise a hung copy target
   stalls the writer for about 5 s per write (F-K).
6. **Federated queries: one entity type per request** (F-J). Request normalized output and simplify it client
   side (F-A).
7. **String literals in subscription `q` are written `%22…%22`** (F-I). Avoid `-noNotifyFalseUpdate` (F-H).
8. **Never DELETE a subscription or registration that may point at an unresponsive peer** on 1.12.0: neutralise
   it with a PATCH first, and delete it more than 5 s later (F-N, §5.5).
9. **Use the swarm's own `@context`** (`http://context/cognets-v1.jsonld`), and **change its URL when its
   content changes**: brokers cache contexts by URL, persistently.

---

## 6. Guided demo

`scripts/demo.sh` walks through the scenarios below, explaining each step and waiting for Enter.
`scripts/demo.sh --auto` runs straight through and stops at the first failed check, so it doubles as a
regression test. For a live view, keep the web console (§3) open, or run `./swarmctl watch` in a second
terminal. To cut a device off by hand, use `scripts/device.sh cut|restore|stop|start devN`, or the console.

| # | Step | What to look for (values from the test run) |
|---|---|---|
| 0 | Start from scratch | 21 containers, all brokers and CSRs healthy |
| 1 | Before founding | every broker holds `0 / 0`; the laptop sees nothing |
| 2 | `found --leader dev1 --replica dev2` | reconciler creates 20 objects and backfills 22 entities: **12 registrations, 8 copy subscriptions**; `verify` 11/11 |
| 3 | `probe` | device copies 2–5 ms, swarm copies 5–11 ms, federated reads 3–10 ms |
| 4 | `deploy yolo --submodels 3` | plan in the Leader's DDM → every DDM → each NWO; three results visible on the laptop **~2 s** after the request (1–2 s of it is mocked execution) |
| 5 | **participant dev3 cut off** (frozen) | one federated read takes **5.0 s**; dev3 evicted **~5 s** after the cut; 4 objects retired (neutralised) at once and deleted on a later pass; reads back to ~4 ms; dev3's records still served from the copies |
| 6 | dev3 restored | its NDR rejoins in ~2 s; 4 objects re-created, 9 entities backfilled; `verify` 11/11 |
| 7 | **Leader dev1 cut off** | Replica dev2 takes over **3–4 s** after the cut (era 2, new Replica dev3); copies re-pointed and 30–35 entities backfilled ~3 s later; dev1 evicted after the grace period; two or three reads take 5 s until then; `service yolo` still shows dev1's result |
| 8 | old Leader restored | on its first renewal it learns era 2 and steps down; its 7 stale objects are retired; it is re-admitted: objects still being retired are revived, the rest created, ~50 entities backfilled |
| 9 | `elect --leader dev3` | lock moves in ~0.02 s (era 3); copies re-pointed; `verify` 11/11 |
| 10 | dev4 joins (`--profile join up … dev4-agent`) | **20 registrations, 11 copy subscriptions**; `verify` 11/11 |
| 11 | `findings` | 10 automated reproducers, all REPRODUCED on 1.12.0, see §8; F-N crashes the separate `findings-broker` on purpose |

After every scenario, `demo.sh` also checks Docker's restart counts and reports any container that crashed;
with `--auto`, a crash fails the run. In the reference run no swarm container crashed. Before the two-phase
retirement existed, the same run crashed six brokers, all silently restarted by Docker (§8, F-N).

What `verify` checks:

1. an acting Leader holds the lock, and every member agrees on era and Leader;
2. every broker holds exactly the planned registrations and copy subscriptions, and no copy subscription is `failed`;
3. every member DDM holds the current SwarmContext and GameResult (local copies);
4. the Leader and Replica DDMs hold `Device` and a fresh `DeviceKPI` of every member;
5. the laptop sees every member through federation, and every member DDM reads all `DeviceKPI` in under 1 s;
6. every NDS reads the SwarmContext through its local registration;
7. registrations are read-only: a PATCH sent to an NDS is not forwarded.

---

## 7. Measured results

One host (macOS, OrbStack, Orion-LD amd64 under emulation), so there is no network latency. These are lower
bounds, not cross-site figures.

| Measurement | Value |
|---|---|
| Device record copy (NDS → Leader/Replica DDM) | 2–5 ms |
| Swarm record copy (Leader DDM → member DDM) | 5–11 ms |
| GameResult written by the Leader → NGA notified on each device (copy + local notification) | 2–14 ms |
| Federated `GET /entities?type=…` (3–4 devices, all up) | 3–20 ms |
| Founding (3 devices): lock + 20 objects + backfill | < 1 s |
| Service request → all results readable on the laptop | ~2 s (incl. 1–2 s mocked execution) |
| Device cut off → evicted / objects pointing at it neutralised | ~5 s / ~6 s (deleted 7–15 s later, on the first reconcile pass after the grace period) |
| Leader cut off → Replica holds the lock | 3–4 s (lease timeout 4 s) |
| Federated read while a peer is hung (until its registrations are removed) | **5.0 s each** (1.12.0, not configurable) |
| Planned hand-over | ~0.02 s |

The time-related settings are environment variables (`KPI_PERIOD_S`, `ROUND_PERIOD_S`, `LEASE_TIMEOUT_S`,
`STALE_AFTER_S`, `EVICT_AFTER_S`, and `RECONCILE_PERIOD_S`, which is passed to the CSRs as `CSR_RECONCILE_PERIOD_S`);
defaults are in `docker-compose.yml`.

---

## 8. Orion-LD findings

Found while building the demo, on `fiware/orion-ld:1.12.0`. Every row except F-L and F-M is reproduced by
`./swarmctl findings` on the running system (F-N crashes the separate `findings-broker` on purpose; Docker
restarts it). **Class**: defect, missing feature, configuration, or usage.
"develop" refers to this repository's `develop` branch (unreleased); it was checked by reading the code, not by
running it.

| Id | Finding | Class | Impact for CogNets | Mitigation used here |
|---|---|---|---|---|
| F-0 | Floats are rendered with at most 9 decimals, and values below ~5e-9 as `0`. MongoDB keeps the exact value. | defect | every reader **and every copy** gets the rounded value, so precision is lost permanently in DDM copies (the "six decimals" observed earlier) | keep model weights out of brokers (Model Store), as planned; develop's kbase 0.11.1 changelog claims a fix for tiny values (unverified) |
| F-A | `options=keyValues` is ignored for an entity merged from a local copy and a remote source | defect | federated reads come back in mixed formats | always request normalized; simplify client side |
| F-B | Registration `management.timeout` / `cooldown` are accepted but **not applied**. The forwarding timeout is hard-coded to 5 s, and failed sources are silent (HTTP 200, partial result). | missing feature | each hung peer costs **every federated read 5 s** until its registrations are neutralised | reads off the hot path; retire-on-eviction (§5.5). develop adds a global `-distOpTimeout` (set to 1000 ms here; ignored by 1.12.0), still not per registration |
| F-C | Registrations past `expiresAt` are still used for forwarding | missing feature | `expiresAt` cannot retire peers | explicit retirement by the reconciler |
| F-D | Deletions are not copied by subscriptions; `notificationTrigger` returns 501 | missing feature | deleted records survive in copies | retire by status, never delete replicated records |
| F-H | With `-noNotifyFalseUpdate`, a change of a **String / Object / Array** value counts as "no change" and is not notified (only Int/Float/Bool are compared) | defect (same code on develop) | status changes would never be copied | do not use the flag |
| F-I | Subscription `q` with a literal quoted string (`issuedBy=="dev1"`) is accepted (201), **never matches**, and makes `GET /subscriptions` return **invalid JSON** | defect | silent loss of filtered copies; any client listing subscriptions breaks | write `%22` (`issuedBy==%22dev1%22`), as Orion-LD's own tests do |
| F-J | A federated query with several types (`type=A,B`) through one registration covering both returns **one type only** | defect (same code on develop) | incomplete federated reads | one request per type (`Broker.query_each`) |
| F-K | A write's notifications are sent on that request's connection thread, after the response, waiting up to ~5 s per receiver (hard-coded; `-httpTimeout` has no effect). A keep-alive client's **next request queues behind it**. | design limit (same code on develop) | a frozen member stalled the Leader's own DDM access until eviction (observed: eviction delayed from 5 s to 16 s) | `Connection: close` on writes; upstream: asynchronous notifications |
| F-L | On **MongoDB 6.0** the legacy driver fails at start-up (`Unsupported OP_QUERY command: listDatabases`, `terminate called …`): the broker never listens, but the container keeps running | configuration | a broker that looks up but is down | MongoDB 4.4 (as in the repo's own compose) plus HTTP health checks. Note: registrations need the legacy driver (`-mongocOnly` does not support them) |
| F-M | "Orion-LD 1.15.0" does not exist: the latest release is **1.12.0** (28 Jan 2026), and this repository reports `post-v1.12.0`. The legacy `GET /version` of 1.12.0 reports `"orion version": "1.15.0-next"`, the NGSIv2 Orion base it forked from, next to `"orionld version": "1.12.0"`: the likely source of the confusion | documentation | version stated inconsistently across project documents | read `orionld version`; pin the image tag (§9) |
| F-N | **Deleting a subscription while its notifications wait on an unresponsive receiver crashes the broker** (use-after-free; reproduced every time with allocation churn). Deleting a **registration** while a request forwarded through it waits crashed the laptop broker once in the demo: this is upstream #1851, fixed on develop (14 Aug 2026), not in 1.12.0. Docker's restart policy hides the crashes (state is in MongoDB). | defect | evicting a frozen device deletes exactly such objects: the first version of this demo crashed **six brokers** in one run, while every check still passed | two-phase retirement (§5.5): PATCH to neutralise, delete ≥ 7 s later; 0 crashes in the reference run. `demo.sh` checks restart counts; `status` shows broker uptimes. Whether develop's new subscription cache (Aug 2026) fixes the subscription case is not verified |

To reproduce F-L:

```bash
docker network create t && docker run -d --rm --network t --name m6 mongo:6.0 && sleep 4
docker run -d --network t --platform linux/amd64 --name o6 -p 19026:1026 fiware/orion-ld:1.12.0 -dbhost m6
sleep 8; docker logs o6 2>&1 | grep -E 'OP_QUERY|terminate'; curl -s localhost:19026/ngsi-ld/ex/v1/version || echo "not listening"
docker rm -f o6 m6; docker network rm t
```

Positive results, kept for the record:
- the full mesh of inclusive `localOnly` registrations never looped;
- `/ex/v1/notify` copies kept every attribute, including ones added later;
- with the two-phase retirement, no swarm broker crashed in a full interactive run of every scenario (Docker
  restart count 0 for every container except `findings-broker`, which F-N crashes on purpose);
- broker state survived container restarts (MongoDB on named volumes).

---

## 9. Broker configuration and versions

All brokers share the settings below (`x-broker-env` in `docker-compose.yml`). They are set as environment
variables, which Orion-LD ignores when it does not know them, so the same file runs both the release and a
`develop` build.

| Variable | Value | Why |
|---|---|---|
| `ORIONLD_EXPERIMENTAL` | `TRUE` | the current implementation, where distributed operations live |
| `ORIONLD_DISTRIBUTED` | `TRUE` | forward requests through registrations |
| `ORIONLD_BROKER_ID` | `devN-nds` / `devN-ddm` / `laptop-broker` | identity in the `Via` header; equals the `hostAlias` that others register for it |
| `ORIONLD_WIP` | `entityMaps` | federated `GET /entities` is still flagged work-in-progress |
| `ORIONLD_TRQ_POOL_SIZE` | `0` | thread per connection: 1.12.0's MHD thread pool corrupts the heap under concurrent load (fixed on develop, #1943) |
| `ORIONLD_DIST_OP_TIMEOUT` | `1000` | forwarding timeout on develop builds; ignored by 1.12.0 (hard-coded 5000 ms) |
| `ORIONLD_MONGO_HOST` / `_DB` | device's MongoDB, `nds` / `ddm` | one MongoDB per device, two databases |
| `ORIONLD_LOG_LEVEL` | `WARN` | |
| *not set*: `ORIONLD_NO_NOTIFY_FALSE_UPDATE` | | F-H |

MongoDB is `mongo:4.4` (F-L), on named volumes so that broker state survives container re-creation.

**Choosing the image.** `ORION_LD_IMAGE` (default `fiware/orion-ld:1.12.0`) and `ORION_LD_PLATFORM` (default
`linux/amd64`) select the broker image. To try this repository's `develop` branch (configurable forwarding
timeout, the registration-cache fixes, the heap-corruption fixes), build an image from the repository root:

```bash
docker build -f docker/Dockerfile-ubi-base -t fiware/orion-ld-base .
docker build -f docker/Dockerfile-ubi -t cognets/orion-ld:develop .
ORION_LD_IMAGE=cognets/orion-ld:develop docker compose up -d --wait
./swarmctl findings
```

The first build is long (it builds all the libraries). Compare the `findings` output with §8.

The demo has only been run with 1.12.0. The `develop` path above follows `docker/README.md` and has not been
exercised here.

---

## 10. swarmctl reference

`./swarmctl <command>` runs the CLI in a container on the demo network.

| Command | Does |
|---|---|
| `status` | roles, era, round, broker uptimes (a reset means a restart), life-signs, federation per broker vs plan (in service + being retired), laptop view, Leader's recent events |
| `watch [--interval S]` | `status`, refreshed live |
| `found --leader D [--replica D]` | found the swarm (mock first election) and wait until the federation has settled |
| `elect --leader D` | planned hand-over of the lock to member D |
| `resign` | force an election: the Leader gives up the lock without naming a successor |
| `leave D` | device D leaves the swarm on purpose (a Leader hands over first); its containers keep running |
| `deploy SERVICE [--submodels N]` | M1 → DSM on the Leader → plan in DDM → NWOs → results; waits until all results are readable on the laptop |
| `service SERVICE` | plan and results of a service, read through the laptop broker |
| `federation [--details] [--all]` | every registration and copy subscription per broker; `--details` adds types, `q` and notification counters |
| `query TYPES [--broker B] [--id ID] [--local] [--repeat N --interval S] [--show] [--multi]` | timed NGSI-LD query on any broker; `--multi` sends all types in one request (F-J) |
| `probe` | end-to-end copy latency and federated read latency |
| `verify` | the checks listed in §6; exit code 1 if any fails |
| `findings` | the reproducers of §8 |
| `reconcile` | ask the Leader's CSR for a pass now |
| `scenario list` / `scenario run NAME [--count N] [--device D]` | the scenarios of §3.4; they run in the `ui` container, which has the Docker socket |

Agents also expose `GET /state` (for example `curl localhost:11080/state`), and every CSR its own status
(`curl localhost:11220/csr/v1/status`): active or passive, lease, last pass, recent events.

---

## 11. Moving to the real integration

**What to keep:**

- The CSR component (`csr/`), as it is: the desired-state plan, the reconcile and backfill rules, the managed id
  prefixes, the Leader fencing. It is already a container of its own with an HTTP API, and nothing in it knows
  about the mocks. Deploy one per Full device next to the brokers. Its input is the swarm state, which the real
  DRM and SGA lock provide ([csr/README.md](csr/README.md), section 3).
- The broker configuration (§9), the self-hosted, versioned `@context`, and the entity classes (§5.2),
  extended with the real entity types.
- `swarmctl verify` as the integration test of the broker layer. It reads only brokers and `/state`, and the
  same checks apply once real blocks replace the mocks.

**What to replace:** each mock with the real block, following the contract in §5.6.

| Mock | Real block |
|---|---|
| NDR's `/join` and `LockState` | the real registration flow and trust list |
| the toy lock | the SGA's Paxos lease (which must also give the CSR of its device the swarm state and the remaining lease: `agent.py`, `csr_tick`) |
| the NDMo | real KPIs, still written to the own NDS every second (they are the life-sign) |

**Open points to settle with the block owners:**

1. **Which block tells the CSR the swarm state.** The reconciler now runs in the CSR component. What is left to
   settle is which real block makes the call on every device (the SGA lock, or the DRM duty), and that the
   enrolment of a device carries the addresses of its brokers. The CSR's own open points, including the
   `/csr/register` and `/csr/discover` endpoints of the architecture document, are in
   [csr/README.md](csr/README.md), section 8.
2. **FL entities.** FLRound and ModelUpdate: copies (asynchronous, as here) or a synchronous write-through, if the
   aggregator needs counted delivery.
3. **Mesh registrations versus targeted ones.** Today the DDM registrations form a full mesh, n(n−1). The
   alternative points them at the Leader and Replica only (2n), which is fewer objects but re-points on every
   election. Measure the mesh at 20 devices first.
4. **Era fencing in the receiving DDMs.** Should a copy from an older era be rejected? The `issuedBy`
   filter prevents echoes, but not a stale Leader that keeps writing, which is the lock's job.
5. **Upstream and the broker image.** Report F-A, F-B, F-H, F-I, F-J, F-K and the subscription side of F-N to the
   Orion-LD project. Decide whether CogNets builds its broker image from this fork's `develop` branch, which has
   the registration side of F-N (#1851) and other crash fixes but is unreleased. Keep the two-phase retirement
   either way: it costs little and does not depend on the broker version.

---

## 12. Limitations

- **The lock is a toy.** It is a majority lease over HTTP with no safety proofs. Its election rule is simple: the
  Replica stands first, the other members one at a time in device-number order. It only moves roles so the
  broker layer can be exercised. Split-brain behaviour is the real lock's responsibility and is not tested here.
- **No security.** No TLS, Keycloak tokens, PEP or signed records. Brokers are open on the demo network.
- **One host, one Docker network.** No cross-site latency, NAT or firewalls. Freezing containers
  (`docker pause`) stands in for a device cut off without warning; `docker stop` stands in for a clean loss.
- **Not covered:** small devices and the hosting part, the Model Store, the Dashboard, the real FL services,
  the DDAG/DLT and MQTT aspects.
- **Up to `MAX_DEVICES` devices** (10 by default, about 170 MB each). Beyond the five in the address book, devices
  are found by naming convention, not discovered: the real system would take broker addresses from the Device
  records, which already carry them.

---

## 13. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `swarmctl` says "No acting leader" | found the swarm first: `./swarmctl found --leader dev1 --replica dev2` |
| brokers stay "starting" for a long time | first start under emulation; `docker compose ps`, then wait for "healthy" |
| a port is in use | change the host side in `docker-compose.yml` (`LAPTOP_PORT` for the laptop broker) |
| behaviour changed after editing `context/cognets-v1.jsonld` | brokers cache contexts by URL, persistently: rename the file (`-v2`) and update `config/swarm.json`, or reset with `docker compose down -v` |
| odd state after experiments | `docker compose --profile join down -v --remove-orphans` and start again |
| `Found orphan containers` warning from Compose | devices added from the console (dev6 and up); `--remove-orphans` removes them |
| a broker's uptime in `status` is lower than the swarm's age | it crashed and Docker restarted it: `docker inspect <container> --format '{{.RestartCount}}'`, then look at its logs; see F-N |
| `./swarmctl: … unbound variable` | old copy of the wrapper (fixed): it now works with the Bash 3.2 that ships with macOS |
| code changes | the Python packages are mounted into the mocks and tools: `docker compose restart dev1-agent …` (no rebuild needed). The CSRs run from their image: `docker compose up -d --build dev1-csr dev2-csr dev3-csr` |
| the Leader's events say "CSR of this device does not take the swarm state" | `docker compose ps dev1-csr` and `docker compose logs dev1-csr`; the federation is not maintained while the Leader's CSR is down, and catches up when it is back |
| the console says Docker is not reachable | the socket is not at `/var/run/docker.sock`: set `DOCKER_SOCKET` and `docker compose up -d ui` |
| the console says its backend does not answer | `docker compose ps ui` and `docker compose logs ui` |
| port 8090 is in use | `UI_PORT=8091 docker compose up -d ui` |

---

## 14. Files

```
cognets-federation-demo/
├── README.md               this document
├── docker-compose.yml      the whole setup
├── swarmctl                wrapper: runs the CLI on the demo network
├── config/swarm.json       address book (brokers and agents of dev1-dev5, laptop broker, @context URL)
├── context/cognets-v1.jsonld   the swarm's JSON-LD @context, served by the `context` service
├── ui/                     the web console page: index.html, app.js, style.css (no build step)
├── scripts/
│   ├── demo.sh             guided walkthrough (--auto: regression run)
│   └── device.sh           cut | restore | stop | start a whole device
├── csr/                    the Context Source Registry: a component of its own   <- broker layer, to keep
│   ├── README.md           what it does, how to run it, its API, what a block has to do
│   ├── Dockerfile, requirements.txt
│   ├── cognets_csr/
│   │   ├── service.py      HTTP API, Leader fencing (lease), reconcile loop
│   │   ├── federation.py   swarm state, plan, reconcile, backfill, two-phase retirement
│   │   ├── ngsild.py       minimal NGSI-LD client (with the F-A/F-J/F-K workarounds)
│   │   └── settings.py     configuration: entity classes, periods
│   ├── tests/              the reconciler against in-memory brokers, the service over HTTP (no Docker needed)
│   └── examples/standalone/    two devices of brokers + CSR only, driven by curl (try.sh)
└── sim/
    ├── Dockerfile, requirements.txt
    └── cognets_sim/
        ├── federation.py   glue to the CSR: the swarm state from the address book, the plan for the tools
        ├── config.py       address book, timing
        ├── ngsild.py       the CSR's NGSI-LD client, re-exported
        ├── agent.py        mocks of the other blocks + Leader duties
        ├── swarmctl.py     operator CLI and verify
        ├── ui.py           web console backend (snapshot, queries, jobs)
        ├── devices.py      device control through the Docker Engine API (off/on, cut, add, remove)
        ├── scenarios.py    failure and change scenarios, with measurements and checks
        ├── findings.py     Orion-LD reproducers
        └── testpeer.py     blackhole and notification counter
```
