#!/usr/bin/env bash
# A Flink cluster with a SQL Gateway in Docker, for the tests:
#   eval "$(scripts/flink.sh start 2.3.1)" && go test ./...
#   scripts/flink.sh stop
set -euo pipefail
name=brokoli-test-flink
stop() {
  docker rm -f "$name-jobs" "$name-tasks" "$name-sql" >/dev/null 2>&1 || true
  docker network rm "$name" >/dev/null 2>&1 || true
}
case ${1:-} in
stop) stop ;;
start)
  image=flink:${2:?the version of Flink}
  stop
  docker network create "$name" >/dev/null
  properties="jobmanager.rpc.address: $name-jobs
rest.address: $name-jobs
taskmanager.numberOfTaskSlots: 8"
  run() { docker run -d --network "$name" -e "FLINK_PROPERTIES=$properties" "$@" >/dev/null; }
  run --name "$name-jobs" -p 127.0.0.1::8081 "$image" jobmanager
  run --name "$name-tasks" "$image" taskmanager
  run --name "$name-sql" -p 127.0.0.1::8083 "$image" /opt/flink/bin/sql-gateway.sh start-foreground \
    -Dsql-gateway.endpoint.rest.address=0.0.0.0 "-Drest.address=$name-jobs"
  cluster=http://$(docker port "$name-jobs" 8081) gateway=http://$(docker port "$name-sql" 8083)
  for _ in $(seq 60); do
    curl -sf "$cluster/overview" 2>/dev/null | grep -q '"slots-available":8' && curl -sf "$gateway/info" >/dev/null 2>&1 && ready=1 && break
    sleep 1
  done
  [ "${ready:-}" ] || { echo "Flink did not start" >&2; exit 1; }
  jars=$(mktemp -d)
  docker cp -q "$name-jobs:/opt/flink/examples/streaming/." "$jars" >&2
  echo "export BROKOLI_TEST_FLINK=$cluster BROKOLI_TEST_FLINK_SQL=$gateway BROKOLI_TEST_FLINK_JARS=$jars"
  ;;
*) echo "usage: $0 start VERSION | stop" >&2; exit 2 ;;
esac
