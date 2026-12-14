#!/bin/sh
# Resilience scenario: 60s of load, with Redis stopped at about 20s and
# restarted at about 40s. Run from anywhere, with the stack already up:
#
#   sh deploy/k6/resilience.sh
set -e
cd "$(dirname "$0")/../.."

docker compose run --rm -T -e SCENARIO=resilience k6 &
sleep 22 # 20s of load plus k6 container start-up
echo ">>> stopping redis"
docker compose stop redis
sleep 20
echo ">>> starting redis"
docker compose start redis
wait
