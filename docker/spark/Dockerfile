# Spark image used by the master, workers, and one-off job runner (jobs, smoke tests, ingest).
#
# Why not the official apache/spark image? Its Python is 3.10, but pyspark 4.3.0 and current pyarrow need 3.11+.
# So we start from Python 3.12, add Java 17, and install pyspark from PyPI (it bundles Spark itself).
#
# Jar versions are pinned together on purpose: pyspark 4.3.0 bundles Hadoop 3.5.0, so hadoop-aws must be 3.5.0,
# and hadoop-aws 3.5.0 expects the AWS SDK v2 bundle 2.35.4. Change them together or S3 access breaks.
#
# Layer order matters: pyspark and the big jars come BEFORE requirements-*.txt, so editing a requirements file
# does not re-download ~700 MB of jars.
FROM python:3.12-slim-bookworm

ARG PYSPARK_VERSION=4.3.0
ARG HADOOP_AWS_VERSION=3.5.0
ARG AWS_SDK_BUNDLE_VERSION=2.35.4
ARG POSTGRES_JDBC_VERSION=42.7.14
ARG S3_ANALYTICS_ACCELERATOR_VERSION=1.3.1

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps tini \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

# Spark itself (bundled in the pyspark wheel), available at the conventional path /opt/spark.
RUN pip install --no-cache-dir pyspark==${PYSPARK_VERSION} \
    && ln -s "$(python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')" /opt/spark
ENV SPARK_HOME=/opt/spark \
    PATH=/opt/spark/bin:$PATH \
    SPARK_LOG_DIR=/tmp/spark-logs \
    SPARK_WORKER_DIR=/tmp/spark-work

# S3 connector + AWS SDK, and the Postgres JDBC driver. Spark is a JVM program, so these are Java jars.
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}/bundle-${AWS_SDK_BUNDLE_VERSION}.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/spark/jars/
# hadoop-aws 3.5.0 declares this as a compile dependency (version from hadoop-project 3.5.0). Without it, any s3a:// access
# fails with NoClassDefFoundError: software/amazon/s3/analyticsaccelerator/request/ObjectClient.
ADD https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${S3_ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${S3_ANALYTICS_ACCELERATOR_VERSION}.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/hadoop-aws-*.jar /opt/spark/jars/bundle-*.jar /opt/spark/jars/postgresql-*.jar /opt/spark/jars/analyticsaccelerator-s3-*.jar

# Our own Python packages (changes most often, so it comes last).
COPY requirements-spark.txt requirements-dev.txt /tmp/
RUN pip install --no-cache-dir -r /tmp/requirements-spark.txt -r /tmp/requirements-dev.txt

RUN useradd --create-home --uid 185 spark && mkdir -p /app /checkpoints /tmp/spark-logs /tmp/spark-work \
    && chown -R spark:spark /app /checkpoints /tmp/spark-logs /tmp/spark-work
WORKDIR /app
USER spark
ENTRYPOINT ["tini", "--"]
