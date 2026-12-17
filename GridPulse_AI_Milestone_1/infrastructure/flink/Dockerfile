FROM maven:3.9.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY flink-jobs/infra-smoke/pom.xml .
COPY flink-jobs/infra-smoke/src src
RUN mvn -B -ntp package && mkdir /jars && \
    mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy -Dartifact=org.apache.flink:flink-sql-connector-kafka:3.3.0-1.20 -DoutputDirectory=/jars && \
    mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy -Dartifact=org.apache.iceberg:iceberg-flink-runtime-1.20:1.9.2 -DoutputDirectory=/jars && \
    mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy -Dartifact=org.apache.iceberg:iceberg-aws-bundle:1.9.2 -DoutputDirectory=/jars && \
    mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy -Dartifact=org.apache.hadoop:hadoop-client-api:3.4.1 -DoutputDirectory=/jars && \
    mvn -B -ntp org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy -Dartifact=org.apache.hadoop:hadoop-client-runtime:3.4.1 -DoutputDirectory=/jars
FROM flink:1.20.2-scala_2.12-java17
USER root
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop /opt/flink/usrlib && \
    cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/ && \
    chown -R flink:flink /opt/flink/usrlib
COPY --from=build /jars/*.jar /opt/flink/lib/
COPY --from=build /src/target/infra-smoke-1.0.0.jar /opt/flink/usrlib/infra-smoke.jar
USER flink
