#!/usr/bin/env bash
# Flink, Hadoop sınıflarını HADOOP_CLASSPATH üzerinden yükler.
set -e
export HADOOP_CLASSPATH="$(/opt/hadoop/bin/hadoop classpath)"
exec /docker-entrypoint.sh "$@"
