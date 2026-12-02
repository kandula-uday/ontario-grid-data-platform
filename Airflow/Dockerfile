FROM apache/airflow:3.4.0-python3.11
USER root
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"
USER airflow
RUN pip install --no-cache-dir pyspark==3.5.10 delta-spark==3.3.2 python-dotenv==1.0.1 pytest==8.3.4
ARG MVN=https://repo1.maven.org/maven2
RUN cd "$(python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')/jars" && \
    curl -fsSLO $MVN/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar && \
    curl -fsSLO $MVN/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar && \
    curl -fsSLO $MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fsSLO $MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar