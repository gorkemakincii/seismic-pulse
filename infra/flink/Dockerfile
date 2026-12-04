# Flink 2.2.1 + Hadoop 3.4.1 istemcisi (HDFS FileSink ve checkpoint'ler için).
# Hadoop jar'ları kursun kullandığı imajdan kopyalanır: aynı sürüm, ayrı indirme yok.
FROM apache/hadoop:3.4.1 AS hadoop

FROM flink:2.2.1-scala_2.12-java21
COPY --from=hadoop /opt/hadoop /opt/hadoop
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
COPY core-site.xml hdfs-site.xml /opt/hadoop/etc/hadoop/
# Flink 2.x imajı build'i 'flink' kullanıcısıyla yürütür: chmod yerine COPY --chmod.
COPY --chmod=755 hadoop-entrypoint.sh /hadoop-entrypoint.sh
RUN mkdir -p /opt/flink/usrlib
ENTRYPOINT ["/hadoop-entrypoint.sh"]
