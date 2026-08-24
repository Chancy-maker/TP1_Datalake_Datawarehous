#!/bin/bash
set -e

HOST="spark-master"
PORT="7077"
MAX_ATTEMPTS=30
ATTEMPT=0

SCRIPT="${1:?Usage: wait_for_spark_master.sh <script.py> (ex: silver_job.py, gold_job.py)}"

echo "En attente du Spark master (${HOST}:${PORT})..."
until (echo > /dev/tcp/${HOST}/${PORT}) >/dev/null 2>&1; do
  ATTEMPT=$((ATTEMPT + 1))
  if [ "$ATTEMPT" -ge "$MAX_ATTEMPTS" ]; then
    echo "Spark master indisponible après ${MAX_ATTEMPTS} tentatives, abandon."
    exit 1
  fi
  echo "Spark master pas encore prêt (tentative ${ATTEMPT}/${MAX_ATTEMPTS})..."
  sleep 2
done

echo "Spark master disponible, soumission de ${SCRIPT}."
exec /opt/spark/bin/spark-submit \
  --master spark://${HOST}:${PORT} \
  --jars /opt/spark/jars/postgresql-42.7.3.jar \
  --py-files /app/common.py \
  --conf spark.driver.memory=1g \
  --conf spark.executor.memory=1g \
  --conf spark.executor.cores=1 \
  --conf spark.cores.max=2 \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.default.parallelism=4 \
  --conf spark.ui.showConsoleProgress=false \
  /app/${SCRIPT}
