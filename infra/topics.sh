#!/usr/bin/env bash
# Seismic Pulse Kafka topic'leri (spec §3; teslim paketi "cluster and topic setup").
# Kaynak topic'ler kursun producer'larıyla aynı ayarlarla (12 / 1 partition, retention sonsuz: replay set proje boyunca
# Kafka'da kalır, spec §3.3); türetilmiş topic'ler live job'ın KafkaOut çıktısı.
#   infra/topics.sh            (var olanlara dokunmaz)
set -e
export MSYS_NO_PATHCONV=1
K="docker exec seismic-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
mk() {  # ad partition [ek config]
  $K --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 \
     --config retention.ms=-1 --config max.message.bytes=2097152 ${3:+--config "$3"} >/dev/null
  echo "ok $1 ($2 partition)"
}
mk seis.waveform.chunks 12            # kaynak: anahtar SEED id, Kafka timestamp = chunk başlangıcı
mk seis.catalog.feed 1                # kaynak: available_at sırasıyla (tek partition: toplam sıra)
mk seis.catalog.history 1             # 2000–2020 tamamı, --speed max: eğitim ve bounded geçmiş koşuları (py/produce_to.py)
mk seis.training.chunks 12            # UC4 eğitim pencereleri (py/training_producer.py)
mk seis.triggers 12                   # türetilmiş: anahtar seed_id
mk seis.candidates 1                  # türetilmiş: anahtar candidate_id (tek partition: durum sırası)
mk seis.predictions 1                 # türetilmiş: anahtar entity_id (UC4 alarmları + UC3 tahminleri)
$K --list
