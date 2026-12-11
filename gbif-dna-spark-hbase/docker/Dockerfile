# Simple image that copies the shaded jar of a previous build into a specific location.
# Used by SparkApplications (see k8s/vsearch-hbase) to access the job jar as local:///jobs/gbif-dna-spark-hbase.jar
FROM docker.gbif.org/gbif/base-image:1.0.0
ARG JAR_FILE=${JAVA_JAR_FILE}
USER root
RUN mkdir /jobs
COPY --chown=1000:1000 "./target/${JAR_FILE}" "/jobs/gbif-dna-spark-hbase.jar"
USER gbif
