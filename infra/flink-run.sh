#!/usr/bin/env bash
# JobManager konteynerinde `flink run` çalıştırır.
# `docker exec` ile açılan kabukta HADOOP_CLASSPATH yok (entrypoint yalnızca ana süreçte ayarlar);
# o olmadan istemci hdfs:// şemasını tanımaz ve FileSink kurulurken düşer.
#   infra/flink-run.sh -d -c edu.hpdp.seismicpulse.spike.SpikeJob --mode live --run-id X ...
set -e
JAR=/opt/flink/usrlib/seismic-pulse-flink-0.1.0.jar
args=()
while [[ $# -gt 0 && "$1" != --* ]] || [[ "$1" == "-d" || "$1" == "-c" ]]; do
  if [[ "$1" == "-c" ]]; then args+=("$1" "$2"); shift 2; else args+=("$1"); shift; fi
done
exec docker exec seismic-jobmanager-1 bash -c \
  'export HADOOP_CLASSPATH="$(/opt/hadoop/bin/hadoop classpath)"; exec flink run "$@"' _ "${args[@]}" "$JAR" "$@"
