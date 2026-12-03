#!/usr/bin/env bash
# Drive the Context Source Registry by hand: this script is the "lock + DRM block" of two devices.
# It needs only curl. Start the stack first:  docker compose up -d --build --wait
# It expects brokers that are still empty: run it once per stack (docker compose down -v in between).
#
# Every step prints what it checks; the script stops at the first check that fails.
set -euo pipefail
cd "$(dirname "$0")"

LINK='Link: <http://context/cognets-v1.jsonld>; rel="http://www.w3.org/ns/json-ld#context"; type="application/ld+json"'
ALPHA_NDS=localhost:21026 ALPHA_DDM=localhost:21027 ALPHA_CSR=localhost:21220
BETA_NDS=localhost:22026  BETA_DDM=localhost:22027  BETA_CSR=localhost:22220

bold()  { printf '\n\033[1m%s\033[0m\n' "$*"; }
upsert() { curl -sf -o /dev/null -X POST "$1/ngsi-ld/v1/entityOperations/upsert?options=update" -H "$LINK" -H 'Content-Type: application/json' -H 'Connection: close' -d "$2"; }
get()    { curl -s "$1/ngsi-ld/v1/entities?type=$2${3:+&$3}" -H "$LINK"; }
count()  { grep -o "$1" | wc -l | tr -d ' '; }
expect() {  # expect "what" actual wanted
  if [ "$2" = "$3" ]; then printf '   PASS  %s (%s)\n' "$1" "$2"; else printf '   FAIL  %s: got %s, wanted %s\n' "$1" "$2" "$3"; exit 1; fi
}
wait_for() {  # wait_for "what" wanted command...   (up to 15 s)
  local what=$1 wanted=$2 got=""; shift 2
  for _ in $(seq 1 30); do got=$("$@" || true); [ "$got" = "$wanted" ] && break; sleep 0.5; done
  expect "$what" "$got" "$wanted"
}

# The swarm state, as the block that holds the lock on a device gives it to the CSR of that device.
state() {  # state LEADER REPLICA ERA LEASE_S
  cat <<EOF
{ "era": $3, "leader": "$1", "replica": "$2", "leaseS": $4,
  "members": [ { "id": "alpha", "nds": "http://alpha-nds:1026", "ddm": "http://alpha-ddm:1026" },
               { "id": "beta",  "nds": "http://beta-nds:1026",  "ddm": "http://beta-ddm:1026" } ] }
EOF
}
put_state() { curl -s -X PUT "$1/csr/v1/swarm" -H 'Content-Type: application/json' -d "$(state "$2" "$3" "$4" "$5")"; }
objects() { echo "$(curl -s "$1/ngsi-ld/v1/csourceRegistrations?limit=1000" | count '"id":"urn:ngsi-ld:ContextSourceRegistration:cognets:csr:') registrations, $(curl -s "$1/ngsi-ld/v1/subscriptions?limit=1000" | count '"id":"urn:ngsi-ld:Subscription:cognets:copy:') copies"; }

bold "1. Each device writes its own record to its own NDS (what an NDR does)"
for d in alpha beta; do
  port=$([ $d = alpha ] && echo $ALPHA_NDS || echo $BETA_NDS)
  upsert "$port" "[{\"id\":\"urn:ngsi-ld:Device:$d\",\"type\":\"Device\",\"status\":{\"type\":\"Property\",\"value\":\"on\"}}]"
done
expect "alpha's DDM holds no Device yet" "$(get $ALPHA_DDM Device local=true | count '"id":"urn:ngsi-ld:Device:')" 0
expect "both CSRs start passive" "$(curl -s $ALPHA_CSR/csr/v1/health | count '"active": false')$(curl -s $BETA_CSR/csr/v1/health | count '"active": false')" 11

bold "2. alpha takes the lock: its block tells its CSR the swarm state, with a lease of 30 s"
put_state $ALPHA_CSR alpha beta 1 30 | grep -o '"active": [a-z]*'
put_state $BETA_CSR  alpha beta 1 0  | grep -o '"active": [a-z]*'
wait_for "alpha's CSR reports the state as applied" 1 sh -c "curl -s $ALPHA_CSR/csr/v1/status | grep -c '\"applied\": true'"
expect "alpha-nds holds" "$(objects $ALPHA_NDS)" "1 registrations, 2 copies"
expect "alpha-ddm holds" "$(objects $ALPHA_DDM)" "1 registrations, 1 copies"
expect "beta-nds holds"  "$(objects $BETA_NDS)"  "1 registrations, 2 copies"
expect "beta-ddm holds"  "$(objects $BETA_DDM)"  "1 registrations, 0 copies"

bold "3. Copies: device records reach the DDMs of the Leader and the Replica (backfilled, then live)"
wait_for "alpha's DDM holds both Device records, local copies" 2 sh -c "curl -s '$ALPHA_DDM/ngsi-ld/v1/entities?type=Device&local=true' -H '$LINK' | grep -o '\"id\":\"urn:ngsi-ld:Device:' | wc -l | tr -d ' '"
upsert $BETA_NDS '[{"id":"urn:ngsi-ld:DeviceKPI:beta","type":"DeviceKPI","cpu":{"type":"Property","value":0.42}}]'
wait_for "a KPI written to beta's NDS is copied to alpha's DDM" 1 sh -c "curl -s '$ALPHA_DDM/ngsi-ld/v1/entities?type=DeviceKPI&local=true' -H '$LINK' | grep -c '0.42'"

bold "4. Swarm records: written by the Leader to its own DDM, copied to every DDM, readable from every NDS"
upsert $ALPHA_DDM '[{"id":"urn:ngsi-ld:SwarmContext:cognets","type":"SwarmContext","era":{"type":"Property","value":1},"issuedBy":{"type":"Property","value":"alpha"}}]'
wait_for "beta's DDM holds the SwarmContext (copy)" 1 sh -c "curl -s '$BETA_DDM/ngsi-ld/v1/entities?type=SwarmContext&local=true' -H '$LINK' | grep -c 'SwarmContext:cognets'"
expect "beta's NDS reads it through its registration (federated read)" "$(get $BETA_NDS SwarmContext | count 'SwarmContext:cognets')" 1
expect "beta's NDS does not hold it itself" "$(get $BETA_NDS SwarmContext local=true | count 'SwarmContext:cognets')" 0

bold "5. Who holds what? The registry as a phone book"
curl -s "$BETA_CSR/csr/v1/discover?type=DeviceKPI"; echo

bold "6. The lock moves to beta (era 2): alpha's CSR goes passive, beta's takes over and re-points the copies"
put_state $ALPHA_CSR beta alpha 2 0  | grep -o '"active": [a-z]*'
put_state $BETA_CSR  beta alpha 2 30 | grep -o '"active": [a-z]*'
wait_for "the swarm copy now leaves beta's DDM" "1 registrations, 1 copies" objects $BETA_DDM
wait_for "the one on alpha's DDM is retired (switched off; deleted 7 s later)" 1 sh -c "curl -s $ALPHA_DDM/ngsi-ld/v1/subscriptions | grep -c '\"description\":\"RETIRED '"
curl -s "$ALPHA_CSR/csr/v1/reconcile" -X POST; echo "   <- alpha's CSR refuses to act: it no longer leads"

bold "7. Fencing: without a renewal the lease runs out, and beta's CSR stops by itself"
put_state $BETA_CSR beta alpha 2 2 | grep -o '"leaseRemainingS": [0-9.]*'
sleep 3
expect "beta's CSR is passive 3 s later" "$(curl -s $BETA_CSR/csr/v1/health | count '"active": false')" 1

bold "All checks passed.  docker compose down -v  removes everything."
