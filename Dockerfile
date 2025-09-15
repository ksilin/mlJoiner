FROM confluentinc/cp-flink:1.20.2-cp1-java17

RUN mkdir -p /opt/flink/usrlib

COPY build/libs/mlJoiner-shadow.jar /opt/flink/usrlib/job.jar

# Note: flink-connector-files not needed - this job only uses Kafka connectors
# RUN curl -L -o /opt/flink/usrlib/connector.jar \
  #      https://repo1.maven.org/maven2/org/apache/flink/flink-connector-files/1.20.2/flink-connector-files-1.20.2.jar