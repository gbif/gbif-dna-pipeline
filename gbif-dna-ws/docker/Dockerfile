# Runtime image for the Spring Boot service.
# Java 17: the HBase client (Hadoop UserGroupInformation) fails on JDK 24+ (Subject.getSubject unsupported),
# and docker.gbif.org/gbif/base-image defaults to Java 11.
FROM eclipse-temurin:17-jre
ARG JAR_FILE
# The Ubuntu 24.04 based image ships an "ubuntu" user/group with UID/GID 1000: replace it with gbif (1000:1000,
# the GBIF image convention)
RUN (userdel --remove ubuntu 2>/dev/null || true) \
 && (groupdel ubuntu 2>/dev/null || true) \
 && groupadd --gid 1000 gbif \
 && useradd --uid 1000 --gid 1000 --home-dir /home/gbif --create-home gbif
COPY --chown=1000:1000 "./target/${JAR_FILE}" /app/gbif-dna-ws.jar
USER gbif
WORKDIR /home/gbif
EXPOSE 8080
# Configure with env vars, e.g. DNA_HBASE_ZOOKEEPERQUORUM, DNA_HBASE_VSEARCHHITSTABLE, or a mounted application.yml
# (SPRING_CONFIG_ADDITIONAL_LOCATION=/home/gbif/config/)
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75", "-jar", "/app/gbif-dna-ws.jar"]
