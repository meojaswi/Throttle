#!/bin/sh
# Failover scenario: how long each instance takes to start answering from
# memory after Redis fails. Run with the stack already up:
#
#   sh deploy/k6/failover.sh          # crash: SIGKILL, connections are closed
#   sh deploy/k6/failover.sh hang     # hang: SIGSTOP, connections stay open
#
# The clock starts just before the signal is sent, inside the Docker VM, so it
# is the same clock the servers log with. "first" is the first request answered
# from memory; "last" is the last request that was still waiting on Redis.
set -e
cd "$(dirname "$0")/../.."
MODE=${1:-crash}
ROUNDS=${ROUNDS:-5}
case $MODE in
  crash) SIG=KILL ;;
  hang) SIG=STOP ;;
  *) echo "usage: failover.sh [crash|hang]" >&2; exit 2 ;;
esac

REDIS=$(docker compose ps -q redis)
# Sees the VM's processes, so it can signal Redis; GNU date has nanoseconds.
# The image has no kill binary, only the shell builtin, hence sh -c below.
HELPER=$(docker run -d --rm --pid=host debian:12-slim sleep 600)
cleanup() {
  [ "$MODE" = hang ] && docker exec "$HELPER" sh -c "kill -CONT $PID" 2>/dev/null
  docker rm -f "$HELPER" >/dev/null
  docker compose start redis >/dev/null 2>&1
}
trap cleanup EXIT

docker compose run --rm -T -e SCENARIO=failover -e DURATION=$((ROUNDS * 14 + 10))s k6 &
K6=$!
sleep 10

round=1
while [ "$round" -le "$ROUNDS" ]; do
  PID=$(docker inspect -f '{{.State.Pid}}' "$REDIS")
  T0=$(docker exec "$HELPER" sh -c "date -u +%FT%T.%NZ; kill -$SIG $PID")
  sleep 4
  for c in $(docker compose ps -q throttle); do
    docker logs --since "$T0" "$c" 2>&1 | grep 'using local fallback' | awk -v t0="$T0" -v r="$round" -v m="$MODE" '
      function sec(s) { split(substr(s, 12), p, ":"); return p[1]*3600 + p[2]*60 + p[3] }
      { split($0, f, "\""); d = (sec(f[4]) - sec(t0)) * 1000
        if (d < 0 || d > 1000) next   # later trips are retries after the cooldown
        if (!n++ || d < first) first = d
        if (d > last) last = d }
      END { if (n) printf "%s round %d: first %.1f ms, last %.1f ms, %d requests\n", m, r, first, last, n
            else printf "%s round %d: no switch seen\n", m, r }'
  done
  if [ "$MODE" = hang ]; then docker exec "$HELPER" sh -c "kill -CONT $PID"; else docker compose start redis >/dev/null 2>&1; fi
  sleep 7
  round=$((round + 1))
done
wait $K6
