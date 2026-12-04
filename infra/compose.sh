#!/usr/bin/env bash
# Kümenin tamamı: kursun compose'u (Kafka, HDFS, Hive) + bizim Flink servislerimiz.
#   infra/compose.sh up -d --build      infra/compose.sh ps      infra/compose.sh down
set -e
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
exec docker compose -p seismic \
  -f "$ROOT/course-assets-v1/course-assets-v1/docker/docker-compose.yml" \
  -f "$ROOT/infra/docker-compose.flink.yml" "$@"
