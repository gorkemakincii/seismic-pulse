# Flink 2.2.1 + Hadoop 3.4.1 istemcisi (HDFS FileSink ve checkpoint'ler için).
# Hadoop jar'ları kursun kullandığı imajdan kopyalanır: aynı sürüm, ayrı indirme yok.
FROM apache/hadoop:3.4.1 AS hadoop

FROM flink:2.2.1-scala_2.12-java21
COPY --from=hadoop /opt/hadoop /opt/hadoop
ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
COPY core-site.xml hdfs-site.xml /opt/hadoop/etc/hadoop/
COPY hadoop-entrypoint.sh /hadoop-entrypoint.sh
RUN chmod +x /hadoop-entrypoint.sh && mkdir -p /opt/flink/usrlib
ENTRYPOINT ["/hadoop-entrypoint.sh"]
