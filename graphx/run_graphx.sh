#!/bin/sh
# Lance le traitement GraphX (Scala) sur le cluster Spark, depuis le conteneur jupyter :
#   docker compose exec jupyter sh /graphx/run_graphx.sh
# Arrêter auparavant les kernels des notebooks pour libérer les cœurs des Workers.
set -e

exec /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 \
  --name "UrgenceNet - Partie 6 - GraphX" \
  --conf spark.driver.host=jupyter \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=768m --conf spark.driver.memory=768m \
  --conf spark.executor.cores=1 \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.jars.ivy=/home/spark/.ivy2 \
  --packages org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.hadoop.fs.s3a.endpoint=minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.access.key=urgenceadmin \
  --conf spark.hadoop.fs.s3a.secret.key=urgence-local-2026 \
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider \
  -i /graphx/GraphXTransfers.scala < /dev/null
