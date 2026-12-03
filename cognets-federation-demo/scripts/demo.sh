#!/usr/bin/env bash
# Guided walkthrough of the CogNets broker federation demo (see README.md, "Guided demo").
#
#   scripts/demo.sh          explain each step, run it, wait for Enter
#   scripts/demo.sh --auto   run straight through (rehearsal / regression test); stops at the first failed check
#
# Tip: keep the web console open (http://localhost:8090), or run `./swarmctl watch` in a second terminal,
# to see roles and federation change live.
set -euo pipefail
cd "$(dirname "$0")/.."
AUTO=0
[ "${1:-}" = "--auto" ] && AUTO=1

bold() { printf '\n\033[1m%s\033[0m\n' "$*"; }
say()  { printf '   %s\n' "$@"; }
pause() { [ $AUTO = 1 ] || read -r -p "   [Enter to continue] " _; }
run()  { printf '\033[2m   $ %s\033[0m\n' "$*"; "$@"; }
check_restarts() {  # a container that Docker had to restart has crashed (findings-broker: F-N crashes it on purpose)
  local list="" c n
  for c in $(docker compose --profile join ps -a --format '{{.Name}}'); do
    case "$c" in *findings-broker*) continue ;; esac
    n=$(docker inspect "$c" --format '{{.RestartCount}}')
    if [ "$n" != "0" ]; then list="$list $c($n)"; fi
  done
  if [ -n "$list" ]; then
    printf '   \033[31mRestarted by Docker after a crash:%s - see README, finding F-N\033[0m\n' "$list"
    if [ $AUTO = 1 ]; then exit 1; fi
  else
    say "No container has crashed so far (Docker restart count 0 everywhere)."
  fi
}
verify_until_ok() {  # the swarm needs a few seconds to settle after a change
  local out; out=$(mktemp)
  for _ in $(seq 1 15); do
    if ./swarmctl verify >"$out" 2>&1; then tail -n 1 "$out"; rm -f "$out"; check_restarts; return 0; fi
    sleep 2
  done
  cat "$out"; rm -f "$out"; check_restarts; return 1
}

bold "0. Start from scratch: 3 Full devices (MongoDB + NDS + DDM + CSR + agent each), the laptop broker and the web console"
pause
run docker compose --profile join down -v --remove-orphans >/dev/null 2>&1 || true
run docker compose up -d --build --wait
sleep 3

bold "1. Before founding: every device holds only its own records"
say "No registrations, no copies: the laptop broker can see nothing."
pause
run ./swarmctl status

bold "2. Found the swarm: dev1 is Leader, dev2 Replica (mock first election)"
say "The Leader's lock tells the CSR of its device the swarm state. That CSR (container dev1-csr) writes the"
say "registrations and copy subscriptions into every broker and backfills the new copy targets."
pause
run ./swarmctl found --leader dev1 --replica dev2
run ./swarmctl federation
verify_until_ok

bold "3. How fast do copies and federated reads travel?"
pause
run ./swarmctl probe

bold "4. Deploy a service: the M-track end to end, through the brokers only"
pause
run ./swarmctl deploy yolo --submodels 3

bold "5. A participant (dev3) is cut off WITHOUT warning"
say "Its containers are frozen: peers still connect, but nothing answers. Watch the federated reads:"
say "each one waits for the frozen peer until the Leader evicts dev3 (~5 s) and its CSR"
say "retires the objects pointing at it: neutralised at once (reads are fast again), deleted 7 s later"
say "(deleting them at once can crash Orion-LD 1.12.0, finding F-N). The data never disappears: copies are local."
pause
run scripts/device.sh cut dev3
run ./swarmctl query Device --repeat 10 --interval 0.5
run ./swarmctl status
check_restarts

bold "6. dev3 comes back: its NDR rejoins through the Leader, the Leader's CSR re-creates its federation"
pause
run scripts/device.sh restore dev3
sleep 6
verify_until_ok

bold "7. The LEADER (dev1) is cut off without warning"
say "The Replica (dev2) takes the lock after the lease timeout (4 s). Its CSR (dev2-csr) becomes active, re-points"
say "every copy to dev2 and a new Replica and backfills it; dev1 is evicted after the grace period."
pause
run scripts/device.sh cut dev1
run ./swarmctl query Device --repeat 12 --interval 1
run ./swarmctl status
check_restarts
say "dev1's records survived its loss - they live in the copies:"
run ./swarmctl service yolo

bold "8. The old Leader comes back: it learns the new era, steps down and rejoins as a participant"
say "Its own CSR stays passive: the lease ran out while it was frozen. The new Leader's CSR removes the"
say "subscriptions it left behind (they could not have echoed: issuedBy filter)."
pause
run scripts/device.sh restore dev1
sleep 6
verify_until_ok
run ./swarmctl status

bold "9. Planned hand-over of the lock to dev3"
pause
run ./swarmctl elect --leader dev3
verify_until_ok

bold "10. A fourth device joins at run time"
say "Registrations grow as n + n(n-1) + n (12 -> 20), copy subscriptions as (n-1) + 2n (8 -> 11)."
pause
run docker compose --profile join up -d --wait dev4-agent
sleep 6
verify_until_ok
run ./swarmctl federation

bold "11. Orion-LD findings, reproduced on the running system"
say "F-N crashes the separate findings-broker on purpose; Docker restarts it. The swarm is not affected."
pause
run ./swarmctl findings
check_restarts

bold "Done.  http://localhost:8090 and  ./swarmctl watch  keep a live view;  docker compose --profile join down -v --remove-orphans  removes everything."
