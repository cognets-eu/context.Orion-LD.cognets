# CogNets Context Source Registry (CSR)

The component that keeps the Orion-LD brokers of a CogNets swarm federated. It runs in its own container,
one per Full device, next to that device's NDS and DDM brokers. It creates and maintains, on every broker of the
swarm:

- the **context source registrations** through which a broker reads what it does not hold itself, and
- the **copy subscriptions** that replicate swarm records to every device and device records to the Leader and
  the Replica, including the backfill of a new copy and the safe retirement of objects that point at a lost device.

Other blocks never create a registration or a copy subscription themselves. **One block per device makes one
HTTP call**: it tells the CSR who is in the swarm and who leads it. Everything else is the CSR's job.

> **Which CSR?** In the revised architecture, CSR is the *Context Source Registry*: the federation between the
> devices' brokers. D4.1 and D4.3 use the same three letters for the *Cognitive (AI) Service Repository*, the
> service catalogue ("CSRepo" in the architecture document v1.4). This component is the first one only.

- [1. How it fits](#1-how-it-fits)
- [2. Run it](#2-run-it)
- [3. What your block has to do](#3-what-your-block-has-to-do)
- [4. API](#4-api)
- [5. When it acts: Leader fencing](#5-when-it-acts-leader-fencing)
- [6. What the brokers need](#6-what-the-brokers-need)
- [7. Try it on its own](#7-try-it-on-its-own)
- [8. Open points with the architecture document](#8-open-points-with-the-architecture-document)
- [9. Limits](#9-limits)

---

## 1. How it fits

```mermaid
flowchart LR
  subgraph D["every Full device"]
    L["lock + DRM duty<br/>(SGA, DRM)"]
    C["CSR<br/>:8220"]
    N[("NDS")]
    M[("DDM")]
  end
  O[("brokers of the<br/>other devices,<br/>observer brokers")]
  L -- "PUT /csr/v1/swarm<br/>swarm state + lease" --> C
  C -- "NGSI-LD: registrations,<br/>subscriptions, backfill" --> N
  C --> M
  C -- "only while its<br/>device leads" --> O
```

The same image runs on every Full device. A CSR is **passive** until the lock block of its own device tells it
that this device is the Leader, with a lease. While the lease is renewed, that one CSR reconciles every broker of
the swarm; all the others change nothing. When the Leader changes, the CSR of the new Leader takes over by
itself, because its own block starts giving it a lease. Nothing has to be moved or restarted.

What it creates is described in the federation demo's README (`../README.md`, section 5: the three mechanisms, the
entity classes, the payloads, the two-phase retirement). In short, for `n` members:

| Object | Where | Count |
|---|---|---|
| registration *local*: NDS reads its own DDM, swarm types | every NDS | n |
| registration *mesh*: DDM reads every other DDM, device types | every DDM | n(n−1) |
| registration *observer*: an observer broker reads every DDM, all types | every observer broker | n each |
| swarm copy: Leader DDM → every other DDM | Leader DDM | n−1 |
| device copy: NDS → Leader DDM and Replica DDM | every NDS | 2n |

All of them have ids under `urn:ngsi-ld:ContextSourceRegistration:cognets:csr:` and
`urn:ngsi-ld:Subscription:cognets:copy:`. The CSR touches nothing else on a broker, so the subscriptions your
own blocks create are safe as long as they stay out of those two prefixes.

---

## 2. Run it

```bash
docker build -t cognets/csr .
```

```bash
docker run -d --name dev1-csr -p 8220:8220 -e CSR_DEVICE_ID=dev1 -e CSR_CONTEXT_URL=http://context/cognets-v1.jsonld cognets/csr
```

In Compose, next to the device's brokers:

```yaml
  dev1-csr:
    image: cognets/csr
    restart: unless-stopped
    environment:
      CSR_DEVICE_ID: dev1
      CSR_CONTEXT_URL: http://context/cognets-v1.jsonld
    ports: ["8220:8220"]
```

It needs no volume and no start order: it holds no data of its own (section 9), and brokers that are not up yet
are simply retried on the next pass. The image has a health check (`GET /csr/v1/health`), so
`depends_on: { dev1-csr: { condition: service_healthy } }` works for the block that talks to it.

### Configuration

| Variable | Default | Meaning |
|---|---|---|
| `CSR_DEVICE_ID` | **required** | id of the device this CSR runs on, exactly as the swarm state names it in `leader` and `members[].id` |
| `CSR_CONTEXT_URL` | **required** | the swarm's JSON-LD `@context`, sent as `Link` header with every broker request. Every broker must be able to fetch it |
| `CSR_PORT` | `8220` | HTTP port |
| `CSR_SWARM_TYPES` | `SwarmContext,SwarmMembership,GameResult,Model,Submodel,SwarmProbe` | entity types written by the Leader to its DDM and copied to every DDM |
| `CSR_DEVICE_TYPES` | `Device,DeviceKPI,NodeBid,WorkloadStatus,DeviceProbe` | entity types written by a device to its NDS and copied to the DDMs of the Leader and the Replica |
| `CSR_ORIGIN_ATTR` | `issuedBy` | attribute of a swarm record that names the device that wrote it (echo suppression, section 3) |
| `CSR_RECONCILE_PERIOD_S` | `5` | a pass at least this often while active, even if nothing changed |
| `CSR_RETIRE_GRACE_S` | `7` | time between switching an object off and deleting it; must stay above Orion-LD's 5 s request limit |
| `CSR_MAX_LEASE_S` | `30` | longest lease accepted; a longer `leaseS` is cut down to this |
| `CSR_FORMER_TTL_S` | `3600` | how long the brokers of a device that left are still cleaned up |
| `CSR_LOG_LEVEL` | `INFO` | |

**Every CSR of a swarm must get the same type lists**, otherwise the plan changes with the Leader. A type in
neither list is not federated: it stays on the broker it was written to. `SwarmProbe` and `DeviceProbe` are only
used by the demo's latency probe.

---

## 3. What your block has to do

### 3.1 The block that holds the lock and the membership (SGA lock, DRM duty)

On every device, **tell the CSR of that same device the swarm state**:

```bash
curl -X PUT http://dev1-csr:8220/csr/v1/swarm -H 'Content-Type: application/json' -d '{
  "era": 3,
  "leader": "dev1",
  "replica": "dev2",
  "leaseS": 4,
  "members": [
    { "id": "dev1", "nds": "http://dev1-nds:1026", "ddm": "http://dev1-ddm:1026" },
    { "id": "dev2", "nds": "http://dev2-nds:1026", "ddm": "http://dev2-ddm:1026" },
    { "id": "dev3", "nds": "http://dev3-nds:1026", "ddm": "http://dev3-ddm:1026" }
  ],
  "observers": [ { "id": "laptop-broker", "url": "http://laptop-broker:1026" } ]
}'
```

Three rules:

1. **Send it whenever it changes** (a device joined, left or was evicted; the Leader or the Replica changed; a
   new era). The CSR starts a pass at once when the state differs from the one it had.
2. **While this device holds the lock, send it again before the lease runs out**, with `leaseS` set to how long
   the device may still act as Leader. A lock with a 4 s lease that is renewed every second sends the state
   every second with `leaseS` between 3 and 4. A body identical to the last one costs nothing: it only extends
   the lease.
3. **When this device does not hold the lock, send `leaseS: 0`** (or leave it out). Sending the state on
   non-leading devices is optional but useful: their CSR then answers `discover` and `status`, and it knows which
   brokers to clean up if its device becomes Leader later.

The CSR never elects, never decides who is a member and never extends a lease by itself. It follows what the
lock block of its own device says, and only that.

### 3.2 Every block that reads or writes records

The federation only works if the blocks keep to the contract of the broker layer (`../README.md`, section 5.6).
The points the CSR depends on directly:

- **Write only to the brokers of your own device.** Nothing is ever written through a registration.
- **Swarm records carry `issuedBy` = the id of the device that wrote them** (the Leader). The swarm copy only
  forwards records whose `issuedBy` is the current Leader, which is what stops copies from bouncing between an
  old and a new Leader.
- **Do not delete replicated records**; mark them (`status: left`). Subscriptions do not copy deletions.
- **Do not create, change or delete objects under the two managed id prefixes** (section 1).

---

## 4. API

Base URL `http://<device>-csr:8220`. JSON in, JSON out. No authentication (section 9).

| Method and path | Purpose |
|---|---|
| `PUT /csr/v1/swarm` | give the swarm state and the lease (section 3.1). `POST` is accepted too. Returns the status |
| `GET /csr/v1/swarm` | the swarm state as last given, with the defaults filled in |
| `POST /csr/v1/reconcile` | run a pass now. `202` when active, `409` when passive |
| `GET /csr/v1/status` | active or passive, lease, plan size, last pass, recent events, configuration |
| `GET /csr/v1/plan` | every registration and copy subscription each broker should hold, as full NGSI-LD payloads |
| `GET /csr/v1/discover?type=T` | which brokers hold entities of type `T` (also at `/csr/discover`, section 8) |
| `GET /csr/v1/health` | liveness: `{"status": "ok", "device": "dev1", "active": false}` |

### The swarm state (`PUT /csr/v1/swarm`)

| Field | Required | Meaning |
|---|---|---|
| `era` | yes | the lock's era (term) number, an integer ≥ 0. `0` means the swarm is not founded |
| `leader` | no | device id of the Leader; empty or absent when there is none |
| `replica` | no | device id of the Replica |
| `leaseS` | no | seconds this device may still act as Leader. Only counts when `leader` is this CSR's own device |
| `members[]` | yes | every member, the Leader included |
| `members[].id` | yes | device id |
| `members[].nds`, `.ddm` | yes | root URLs of the device's two brokers, as the **other devices** reach them |
| `members[].ndsBrokerId`, `.ddmBrokerId` | no | the brokers' `-brokerId`. Default `<id>-nds` and `<id>-ddm`. Letters, digits, `.`, `_`, `-` only, so set them when the device id is a DID or a URN |
| `observers[]` | no | brokers outside the swarm that read it through federation only (a laptop, the dashboard): `id` (its `-brokerId`) and `url` |

A body the CSR cannot use is answered with `400` and a message that names the field. The state is replaced as a
whole on every call: a member that is no longer listed has left.

### The status (`GET /csr/v1/status`, and the answer to every `PUT /csr/v1/swarm`)

```json
{
  "device": "dev1", "version": "0.1.0", "active": true, "applied": true, "generation": 1,
  "era": 1, "leader": "dev1", "replica": "dev2",
  "members": ["dev1", "dev2", "dev3"], "observers": ["laptop-broker"],
  "leaseRemainingS": 2.23, "updatedAgoS": 0.81,
  "plan": { "registrations": 12, "copySubscriptions": 8 },
  "formerBrokers": [],
  "lastReconcile": {
    "pass": 2, "at": "2026-12-02T09:43:51.555Z", "era": 1, "generation": 1, "seconds": 0.01,
    "registrations": 12, "copySubscriptions": 8,
    "created": 0, "revived": 0, "retired": 0, "deleted": 0,
    "backfilled": {}, "pendingBackfill": [], "unreachable": [], "errors": [],
    "summary": "created 0, revived 0, retired 0, deleted 0, backfilled 0 entities, unreachable []"
  },
  "events": [
    "09:43:51 ACTIVE: dev1 leads era 1 (3 members, replica dev2)",
    "09:43:51 federation: created 20, revived 0, retired 0, deleted 0, backfilled 22 entities, unreachable []"
  ],
  "config": { "contextUrl": "http://context/cognets-v1.jsonld", "swarmTypes": ["..."], "deviceTypes": ["..."] }
}
```

How to read it:

- **`applied: true`** is the answer to "is the state I gave in place?". It means this CSR is active and has
  finished a pass for exactly the state it holds now, without errors: **every broker that answered** holds the
  objects of the plan and has received the records it was owed. It turns `false` the moment the state changes and
  `true` again when the pass for the new state is done, typically some tens of milliseconds later. Poll it after
  a `PUT` if your block has to wait for the federation, for example before it relies on a new member's records
  being readable.
- `generation` counts the changes of the swarm state; `lastReconcile.generation` says which one that pass applied.
- `unreachable` lists the brokers that did not answer in the last pass. A broker that does not answer is not an
  error, so `applied` can be `true` while a member is down: check this list if you need every broker to be
  reached. The objects such a broker should hold are created by the first pass that reaches it.
- `pendingBackfill` lists the copy subscriptions whose target has not yet received the records that existed
  before the copy did, because the target did not answer or a read or write failed. They are tried again on
  every pass. A failed read or write is in `errors`, and keeps `applied` at `false` until it goes through.
- Objects that are no longer wanted are switched off at once and deleted `CSR_RETIRE_GRACE_S` later, so
  `retired` and `deleted` can still be non-zero in the passes after `applied` turned `true`.
- `formerBrokers` are brokers of devices that left the swarm state and are still being cleaned.

### Discover (`GET /csr/v1/discover?type=DeviceKPI`)

```json
{
  "type": "DeviceKPI", "class": "device", "era": 1,
  "sources": [
    { "broker": "dev1-ddm", "url": "http://dev1-ddm:1026", "device": "dev1", "holds": "all", "role": "copy" },
    { "broker": "dev2-ddm", "url": "http://dev2-ddm:1026", "device": "dev2", "holds": "all", "role": "copy" },
    { "broker": "dev1-nds", "url": "http://dev1-nds:1026", "device": "dev1", "holds": "own", "role": "origin" },
    { "broker": "dev2-nds", "url": "http://dev2-nds:1026", "device": "dev2", "holds": "own", "role": "origin" },
    { "broker": "dev3-nds", "url": "http://dev3-nds:1026", "device": "dev3", "holds": "own", "role": "origin" }
  ]
}
```

`holds: all` means the broker has the records of every device, `own` only those of its own device. `role` says
whether it is where the records are written or a copy. `class` is `swarm`, `device`, or `null` for a type that is
not federated (then `sources` is empty). The answer is computed from the swarm state, so any CSR that has been
given the state can answer, passive ones included. A block normally does not need this: a plain NGSI-LD query on
its own broker already goes through the registrations.

---

## 5. When it acts: Leader fencing

A CSR changes brokers only while **both** hold:

- the swarm state names its own device (`CSR_DEVICE_ID`) as `leader`, with `era` > 0, and
- the lease given with that state has not run out.

So:

- A CSR whose lock block crashes, hangs or is cut off stops within one lease. It logs
  `passive: the lease ran out`.
- A Leader that was frozen and comes back does not act on its old view. The lease is counted on the monotonic
  clock, which keeps running while a container is frozen, so the lease has lapsed by the time it wakes up.
- A pass that is under way checks before every single change, and stops as soon as its device no longer leads
  (`pass stopped: no longer the acting Leader`).
- A lease given for another device's leadership is ignored.

Two CSRs can be active at the same time only for as long as two lock blocks both believe they hold the lock,
which is the lock's property to bound (at most one lease). Their plans differ, so objects may be switched off and
on again during that window; nothing is deleted before `CSR_RETIRE_GRACE_S`, and the surviving Leader's next
pass repairs it.

The CSR does not reject a lower `era`: the lock block of its own device is the authority, and a swarm that is
founded again starts from a low era. It logs the step back.

---

## 6. What the brokers need

- **Orion-LD with distributed operations**: `-experimental`, `-distributed`, `-wip entityMaps` (as environment:
  `ORIONLD_EXPERIMENTAL=TRUE`, `ORIONLD_DISTRIBUTED=TRUE`, `ORIONLD_WIP=entityMaps`). Tested with
  `fiware/orion-ld:1.12.0` on MongoDB 4.4. `../README.md`, section 9, has the full list and the reasons.
- **A `-brokerId` on every broker, equal to the id the swarm state gives for it** (`<device>-nds`,
  `<device>-ddm` by default). It becomes the `hostAlias` of the registrations that point at the broker, which is
  how Orion-LD detects loops in the mesh.
- **Reachability**: the CSR of the Leader calls the NGSI-LD API of every broker in the swarm state, the NDS of
  the other devices included, at the URLs given in `members`. Every Full device can become Leader, so every CSR
  needs that route. The brokers also call each other at the same URLs (notifications, forwarded reads).
- **The `@context`** at `CSR_CONTEXT_URL`, reachable from every broker.

---

## 7. Try it on its own

`examples/standalone` runs two devices that consist of brokers and a CSR only: no lock, no DRM, no other block.
`try.sh` plays the lock block with curl and checks the result on the brokers.

```bash
cd examples/standalone
docker compose up -d --build --wait
./try.sh
docker compose down -v
```

It founds a swarm led by `alpha`, shows the registrations and copies appear, a record written to `beta`'s NDS
arrive on `alpha`'s DDM, a swarm record reach `beta`'s DDM and be read through `beta`'s NDS, then moves the lock
to `beta` and lets the lease run out. It prints `PASS` or `FAIL` for each of its 15 checks and expects brokers
that are still empty, so run it once per stack. Use it as the starting point for wiring your own block: replace
`try.sh` with the block.

The tests need no brokers and no Docker network. `tests/test_federation.py` runs the reconciler against brokers
kept in memory (founding, a new Leader, a device that leaves and returns, a target that is down, a pass that is
stopped); `tests/test_service.py` runs the service and checks the API and the fencing over HTTP. With the image:

```bash
docker run --rm -v "$PWD/tests:/app/tests:ro" cognets/csr python -m unittest discover -s tests -v
```

Or with a local Python that has `requests`: `python -m unittest discover -s tests -v`, from this directory.

The full swarm, with mocks of the other blocks, failure scenarios and a web console, is the federation demo one
directory up. Its mock agent (`../sim/cognets_sim/agent.py`, `csr_tick`) is a 30-line example of section 3.1.

---

## 8. Open points with the architecture document

The architecture document v1.4 lists a "Context Source Registry :8220" with `/csr/register` and `/csr/discover`,
and a "CSR reconciler" run by the DRM duty-holder. It gives no request or response format for either endpoint.
This component is the reconciler, as a service, and it listens on 8220. To agree with the owners of the blocks
that call it:

1. **`/csr/discover`.** Implemented as section 4 describes, at `/csr/v1/discover` and at `/csr/discover`. The
   response format is this component's proposal, not a format taken from v1.4. A caller written against another
   format will need a small adapter, or this side changes.
2. **`/csr/register`.** Not implemented. Here, the brokers of a device become known through `members` in the
   swarm state, which the DRM has from the device's enrolment. If devices should announce their brokers to the
   CSR themselves, that is an addition to this API, and it needs a decision on who is trusted to do so.
3. **Where the broker addresses come from.** The CSR takes them from the swarm state. The DRM must therefore
   know a joining device's NDS and DDM URLs before the device's `Device` record has been copied anywhere, which
   means the enrolment call has to carry them.
4. **The type lists.** `CSR_SWARM_TYPES` and `CSR_DEVICE_TYPES` hold the demo's types. FL entities
   (`FLRound`, `ModelUpdate`) and the others need a class each, or stay out of the copies if they travel
   differently (v1.4 writes them through to every broker instead).
5. **One per device or one per swarm.** v1.4 draws the registry both as a block that moves with the Leader and
   as a single deployment. This component is the first: one per Full device, so it survives the loss of any
   device, the Leader included.

---

## 9. Limits

- **No security.** No TLS, no tokens: whoever reaches port 8220 can make the CSR act. Keep it on the device's
  internal network. The brokers are called without credentials too.
- **No state on disk.** The swarm state, the lease and the list of former brokers live in memory. After a restart
  the CSR is passive until the next `PUT /csr/v1/swarm`, which a block that follows rule 2 sends within a second.
  What it manages is stored in the brokers, and retirements carry their own timestamp, so a restart loses little.
  Two things are lost:
  - *the brokers of devices that left*, on a restart: they are no longer cleaned up, unless the device rejoins;
  - *a backfill that was still pending* (`pendingBackfill`), on a restart and also when the Leader changes: the
    CSR of the next Leader does not know about it, so it is not done unless the copy itself is re-created for
    the new Leader. The live copy is not affected, only records that have not changed since before the copy
    was created.
- **A holder that is down gives nothing.** A new copy holder (Leader or Replica DDM) is first filled from the
  other holder, which is the only place where the records of a device that is lost at that moment survive. If
  the other holder does not answer at that moment either, this step is skipped and not repeated.
- **A broker is cleaned up only by a CSR that saw it as a member.** A device that left while another CSR was
  Leader is still cleaned up by the next Leader's CSR if that CSR was given the state at the time (rule 3).
- **Orion-LD 1.12.0 limits apply** as listed in `../README.md`, section 8: a hung peer costs each federated read
  5 s until its registrations are switched off, deletions are not copied, and floats are rounded to 9 decimals.
- **Python 3.12, one process, standard library HTTP server.** Sized for a swarm of tens of devices: a pass makes
  two requests per broker, in parallel.
