#!/usr/bin/env bash
# Kümenin tamamı: kursun compose'u (Kafka, HDFS, Hive) + bizim Flink servislerimiz.
#   infra/compose.sh up -d --build      infra/compose.sh ps      infra/compose.sh down
set -e
ROOT="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
export MSYS_NO_PATHCONV=1  # Git Bash (Windows): docker exec yolları çevrilmesin; ROOT zaten C:/... biçimindedir
ASSETS="$ROOT/course-assets-v1/course-assets-v1"
# Kurs zip'i dosyaları 0600 izniyle saklıyor; Linux'ta bind mount edilen core-site.xml'i hive kullanıcısı
# okuyamaz ve metastore açılmaz. İçerik değişmez (SHA256SUMS geçerli kalır).
[ -d "$ASSETS" ] && chmod -R a+rX "$ASSETS"
exec docker compose -p seismic \
  -f "$ASSETS/docker/docker-compose.yml" \
  -f "$ROOT/infra/docker-compose.flink.yml" "$@"
