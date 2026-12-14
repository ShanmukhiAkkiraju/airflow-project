FROM apache/airflow:2.9.3-python3.11

USER root

# Java runtime for PySpark + curl to fetch the MySQL JDBC driver.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/airflow/jars \
    && curl -fsSL -o /opt/airflow/jars/mysql-connector-j-8.4.0.jar \
       https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar

USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
