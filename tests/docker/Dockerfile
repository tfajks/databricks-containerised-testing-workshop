FROM deltaio/delta-docker:4.0.0 AS delta

FROM delta AS config
ARG WORKDIR=/opt/spark/work-dir

USER root

# Install testcontainers and kafka
RUN pip install --quiet "testcontainers[kafka]" kafka-python

RUN mkdir -p /opt/spark/conf && \
    echo "spark.driver.extraJavaOptions -Divy.cache.dir=/tmp -Divy.home=/tmp -Dio.netty.tryReflectionSetAccessible=true" >> /opt/spark/conf/spark-defaults.conf && \
    echo "spark.executor.extraJavaOptions -Divy.cache.dir=/tmp -Divy.home=/tmp -Dio.netty.tryReflectionSetAccessible=true" >> /opt/spark/conf/spark-defaults.conf && \
    echo "spark.sql.extensions io.delta.sql.DeltaSparkSessionExtension" >> /opt/spark/conf/spark-defaults.conf && \
    echo "spark.sql.catalog.spark_catalog org.apache.spark.sql.delta.catalog.DeltaCatalog" >> /opt/spark/conf/spark-defaults.conf && \
    echo "spark.jars.packages io.delta:${DELTA_PACKAGE_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1" >> /opt/spark/conf/spark-defaults.conf

# Install additional libraries
COPY tests/requirements.txt ${WORKDIR}/requirements.txt
RUN pip install --quiet -r ${WORKDIR}/requirements.txt

FROM config AS startup

# # Add modules to python path
ENV PYTHONPATH="${WORKDIR}/module:${PYTHONPATH}"

# Disable entrypoint from base image
ENTRYPOINT []