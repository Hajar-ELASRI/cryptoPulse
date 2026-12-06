# HBase on HDFS for the `hadoop` profile (docs/hadoop-hbase.md section 8, Hajar).
# Built on the Hadoop image so that the HBase containers also have `hdfs`, `mapred` and `yarn`
# and the same generated Hadoop configuration (hadoop/hadoop.env): `hadoop-init` and
# `batch/run_daily_volume.sh` run inside this image.
ARG HADOOP_IMAGE=apache/hadoop:3.4.3
FROM ${HADOOP_IMAGE}

ARG HBASE_VERSION=2.5.16
ARG HBASE_SHA512=d7ffcbcd8c8905f0f72af0d8c5e63ccc5221fd4cda3183a79ffe19fe89245d8d8a2d3c7074ab58877a9c13dd4a9fbc3dc2ec56c7ea305082eabb02b3a7d1932f

USER root
# dlcdn only keeps the current releases; the archive keeps every release.
RUN set -eux; \
    file="hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz"; \
    curl -fsSL --retry 3 -o /tmp/hbase.tgz "https://dlcdn.apache.org/hbase/${HBASE_VERSION}/${file}" \
      || curl -fsSL --retry 3 -o /tmp/hbase.tgz "https://archive.apache.org/dist/hbase/${HBASE_VERSION}/${file}"; \
    echo "${HBASE_SHA512}  /tmp/hbase.tgz" | sha512sum -c -; \
    tar -xzf /tmp/hbase.tgz -C /opt; \
    mv "/opt/hbase-${HBASE_VERSION}-hadoop3" /opt/hbase; \
    rm -rf /tmp/hbase.tgz /opt/hbase/docs; \
    mkdir -p /var/log/hbase; \
    chown -R hadoop:users /opt/hbase /var/log/hbase

COPY --chown=hadoop:users hbase-site.xml /opt/hbase/conf/hbase-site.xml
COPY --chown=hadoop:users init/ /opt/cryptopulse/init/

USER hadoop
# HBase ships its own Hadoop client jars: add only the Hadoop configuration directory (written
# at start by the entrypoint from hadoop/hadoop.env) to its classpath, not a second set of jars.
# No HBASE_CONF_DIR (HBase defaults to $HBASE_HOME/conf): the entrypoint reads any
# `<NAME>_CONF_<KEY>` variable as a config file to write and fails on it.
ENV HBASE_HOME=/opt/hbase \
    HBASE_LOG_DIR=/var/log/hbase \
    HBASE_MANAGES_ZK=false \
    PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/opt/hadoop/bin:/opt/hbase/bin \
    HBASE_DISABLE_HADOOP_CLASSPATH_LOOKUP=true \
    HBASE_CLASSPATH=/opt/hadoop/etc/hadoop
# The base image's entrypoint (/opt/starter.sh) writes the Hadoop *-site.xml files, then runs
# the command given by Compose: `hbase master start`, `hbase regionserver start`, ...
