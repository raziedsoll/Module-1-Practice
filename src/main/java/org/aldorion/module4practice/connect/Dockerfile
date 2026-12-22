FROM quay.io/debezium/connect:3.3.2.Final

ADD --chmod=0644 https://github.com/prometheus/jmx_exporter/releases/download/1.4.0/jmx_prometheus_javaagent-1.4.0.jar /opt/jmx/jmx-prometheus-javaagent.jar
COPY kafka-connect.yml /opt/jmx/kafka-connect.yml
