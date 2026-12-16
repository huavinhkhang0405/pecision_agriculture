#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JARS_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)/opt/jars"
MAVEN_BASE="https://repo1.maven.org/maven2"

mkdir -p "${JARS_DIR}"

# Exact 6 JARs required for Spark 3.5.3 / Scala 2.12 / Delta Lake 3.2.1 / Kafka 0-10
JAR_PATHS=(
  "io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar"
  "io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar"
  "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar"
  "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar"
  "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar"
  "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar"
)

verify_jar() {
  local jar_file="$1"
  [[ -s "${jar_file}" ]] && python3 -m zipfile -t "${jar_file}" >/dev/null 2>&1
}

download_file() {
  local url="$1"
  local tmp_file="$2"
  if command -v curl >/dev/null 2>&1; then
    curl -fSL --retry 3 --retry-delay 2 -o "${tmp_file}" "${url}"
  elif command -v wget >/dev/null 2>&1; then
    wget -q --tries=3 -O "${tmp_file}" "${url}"
  else
    echo "ERROR: Neither curl nor wget is available." >&2
    return 1
  fi
}

for rel_path in "${JAR_PATHS[@]}"; do
  jar_name="$(basename "${rel_path}")"
  dest="${JARS_DIR}/${jar_name}"
  url="${MAVEN_BASE}/${rel_path}"

  if [[ -f "${dest}" ]] && verify_jar "${dest}"; then
    echo "OK (cached): ${jar_name}"
    continue
  fi

  tmp_dest="${dest}.tmp"
  rm -f "${tmp_dest}"
  echo "Downloading ${jar_name} from ${url} ..."
  if ! download_file "${url}" "${tmp_dest}"; then
    rm -f "${tmp_dest}"
    echo "ERROR: Failed to download ${url}" >&2
    exit 1
  fi

  if ! verify_jar "${tmp_dest}"; then
    rm -f "${tmp_dest}"
    echo "ERROR: Downloaded file is empty or corrupt ZIP/JAR: ${jar_name}" >&2
    exit 1
  fi

  mv -f "${tmp_dest}" "${dest}"
  echo "OK (downloaded): ${jar_name}"
done

# Final verification pass over all 6 JARs
for rel_path in "${JAR_PATHS[@]}"; do
  jar_name="$(basename "${rel_path}")"
  dest="${JARS_DIR}/${jar_name}"
  if ! verify_jar "${dest}"; then
    echo "ERROR: Final verification failed for ${dest}" >&2
    exit 1
  fi
done

echo "All ${#JAR_PATHS[@]} JARs verified in ${JARS_DIR}."
