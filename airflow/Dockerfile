FROM apache/airflow:3.3.2-python3.12

# ---- Java 17 for Spark (PySpark drives a JVM) ----
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# ---- Pipeline tools in their OWN virtualenv (never clash with Airflow's libraries) ----
RUN python -m venv /opt/pipeline_venv && chown -R airflow:0 /opt/pipeline_venv
USER airflow
COPY requirements-pipeline.txt /tmp/requirements-pipeline.txt
RUN /opt/pipeline_venv/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline.txt

# ---- Pre-download Spark connector jars + DuckDB extensions at build time ----
RUN /opt/pipeline_venv/bin/python -c "from delta import configure_spark_with_delta_pip; from pyspark.sql import SparkSession; s = configure_spark_with_delta_pip(SparkSession.builder.master('local[1]'), extra_packages=['org.apache.hadoop:hadoop-aws:3.3.4']).getOrCreate(); s.stop()"
RUN /opt/pipeline_venv/bin/python -c "import duckdb; c = duckdb.connect(); c.install_extension('httpfs'); c.install_extension('delta')"
