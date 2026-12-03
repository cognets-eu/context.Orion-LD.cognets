#!/usr/bin/env bash
# Simulate what happens to a whole Full device (its MongoDB, NDS, DDM, CSR and agent at once).
#
#   scripts/device.sh cut     dev3   # cut off WITHOUT warning: containers frozen (docker pause).
#                                    # Peers still connect, but nothing ever answers -> timeouts.
#   scripts/device.sh restore dev3   # unfreeze: the device comes back with its old state
#   scripts/device.sh stop    dev3   # clean loss: containers stopped, the host name disappears -> fast failures
#   scripts/device.sh start   dev3   # boot the device again
set -euo pipefail
cd "$(dirname "$0")/.."
action=${1:?usage: device.sh cut|restore|stop|start devN}
dev=${2:?usage: device.sh cut|restore|stop|start devN}
services=("$dev-agent" "$dev-csr" "$dev-nds" "$dev-ddm" "$dev-mongo")
profile=()
[ "$dev" = dev4 ] && profile=(--profile join)
case "$action" in
  cut)     docker compose ${profile[@]+"${profile[@]}"} pause   "${services[@]}" ;;
  restore) docker compose ${profile[@]+"${profile[@]}"} unpause "${services[@]}" ;;
  stop)    docker compose ${profile[@]+"${profile[@]}"} stop    "${services[@]}" ;;
  start)   docker compose ${profile[@]+"${profile[@]}"} start   "${services[@]}" ;;
  *) echo "unknown action $action" >&2; exit 2 ;;
esac
echo "$(date -u +%H:%M:%S) $dev: $action"
