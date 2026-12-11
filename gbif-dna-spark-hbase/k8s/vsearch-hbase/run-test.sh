#!/usr/bin/env bash
# Builds the shaded jar, copies it to HDFS on the test cluster and (re)submits the vsearch HBase export job.
set -euo pipefail
cd "$(dirname "$0")/../../.."
mvn clean package -DskipTests -pl gbif-dna-spark-hbase -am
# the shaded jar is the main artifact; skip original-*.jar
JAR=$(ls gbif-dna-spark-hbase/target/gbif-dna-spark-hbase-*.jar)
rclone --progress copyto "${JAR}" test:/tmp/gbif-dna-spark-hbase.jar
kubectl --context test -n test delete -f gbif-dna-spark-hbase/k8s/vsearch-hbase/manifest-test.yaml --ignore-not-found
kubectl --context test -n test apply -f gbif-dna-spark-hbase/k8s/vsearch-hbase/manifest-test.yaml
