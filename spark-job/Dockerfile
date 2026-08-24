FROM apache/spark:3.5.9-scala2.12-java17-python3-r-ubuntu

USER root

# Driver JDBC PostgreSQL, nécessaire pour lire/écrire dans Postgres depuis Spark
ADD https://jdbc.postgresql.org/download/postgresql-42.7.3.jar /opt/spark/jars/postgresql-42.7.3.jar
RUN chmod 644 /opt/spark/jars/postgresql-42.7.3.jar

WORKDIR /app
COPY common.py silver_job.py gold_job.py wait_for_spark_master.sh ./
RUN chmod +x wait_for_spark_master.sh

ENTRYPOINT ["./wait_for_spark_master.sh"]
CMD ["silver_job.py"]
