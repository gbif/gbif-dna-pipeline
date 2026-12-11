#!/usr/bin/env bash
# Builds the shaded jar, copies it to HDFS on the production cluster and (re)submits the vsearch HBase export job.
set -euo pipefail
cd "$(dirname "$0")/../../.."
mvn clean package -DskipTests -pl gbif-dna-spark-hbase -am
# the shaded jar is the main artifact; skip original-*.jar
JAR=$(ls gbif-dna-spark-hbase/target/gbif-dna-spark-hbase-*.jar)
rclone --progress copyto "${JAR}" prod:/tmp/gbif-dna-spark-hbase.jar
kubectl --context production -n production delete -f gbif-dna-spark-hbase/k8s/vsearch-hbase/manifest-prod.yaml --ignore-not-found
kubectl --context production -n production apply -f gbif-dna-spark-hbase/k8s/vsearch-hbase/manifest-prod.yaml
