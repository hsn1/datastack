#!/bin/sh

set -eu

export HADOOP_HOME=${HADOOP_HOME:-/opt/hadoop-3.2.0}
export HADOOP_CLASSPATH=${HADOOP_CLASSPATH:-${HADOOP_HOME}/share/hadoop/tools/lib/aws-java-sdk-bundle-1.11.375.jar:${HADOOP_HOME}/share/hadoop/tools/lib/hadoop-aws-3.2.0.jar}
export JAVA_HOME=${JAVA_HOME:-/opt/java/openjdk}
export METASTORE_DB_HOSTNAME=${METASTORE_DB_HOSTNAME:-localhost}
export HMS_HOME=${HIVE_HOME:-/opt/apache-hive-metastore-3.1.3-bin}

MYSQL='mysql'
POSTGRES='postgres'

wait_for_port() {
  hostname="$1"
  port="$2"

  echo "Waiting for database on ${hostname} to launch on ${port} ..."
  while ! nc -z "${hostname}" "${port}"; do
    sleep 1
  done
  echo "Database on ${hostname} is up and running."
}

ensure_schema() {
  db_type="$1"

  echo "Checking apache hive metastore schema for ${db_type}"
  if "${HMS_HOME}/bin/schematool" -dbType "${db_type}" -info >/dev/null 2>&1; then
    echo "Metastore schema already exists, skipping initialization."
  else
    echo "Metastore schema not found, initializing ${db_type} schema."
    "${HMS_HOME}/bin/schematool" -dbType "${db_type}" -initSchema
  fi
}

if [ "${METASTORE_TYPE}" = "${MYSQL}" ]; then
  wait_for_port "${METASTORE_DB_HOSTNAME}" 3306
  ensure_schema mysql
  exec "${HMS_HOME}/bin/start-metastore"
fi

if [ "${METASTORE_TYPE}" = "${POSTGRES}" ]; then
  wait_for_port "${METASTORE_DB_HOSTNAME}" 5432
  ensure_schema postgres
  exec "${HMS_HOME}/bin/start-metastore"
fi

echo "Unsupported METASTORE_TYPE: ${METASTORE_TYPE}" >&2
exit 1
