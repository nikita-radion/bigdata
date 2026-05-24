FROM flink:1.18

RUN apt-get update && \
    apt-get install -y python3 python3-pip python3-venv && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

RUN pip3 install \
    apache-flink==1.18.1 \
    apache-flink-libraries==1.18.1

ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.1.2-1.18/flink-connector-jdbc-3.1.2-1.18.jar /opt/flink/lib/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.1/postgresql-42.7.1.jar /opt/flink/lib/

RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar \
              /opt/flink/lib/flink-connector-jdbc-3.1.2-1.18.jar \
              /opt/flink/lib/postgresql-42.7.1.jar
