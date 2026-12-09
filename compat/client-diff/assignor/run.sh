#!/usr/bin/env bash
# Regenerates nisshi-sans-io/tests/it/assignor/java-assignments.txt by running Apache Kafka's
# client assignors on cases.txt and on seeded random cases.
#
# Needs: java 17 or later, and curl to fetch kafka-clients and slf4j-api from Maven Central into
# target/compat/client-diff/ on the first run. The oracle's own log, with each case on which a
# Java assignor threw, goes to target/compat/client-diff/assignor-oracle.log.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../../.." && pwd)
kafka_version=3.9.1
slf4j_version=1.7.36
jars="$root/target/compat/client-diff"
log="$jars/assignor-oracle.log"
output="$root/nisshi-sans-io/tests/it/assignor/java-assignments.txt"

if ! command -v java >/dev/null; then
    echo "run.sh: needs java 17 or later on the PATH" >&2
    exit 1
fi

java_version=$(java -XshowSettings:properties -version 2>&1 | awk -F' = ' '/java.specification.version/ {print $2}')
if [[ -z "$java_version" || "${java_version%%.*}" -lt 17 ]]; then
    echo "run.sh: needs java 17 or later, found ${java_version:-an unknown version}" >&2
    exit 1
fi

fetch() {
    local path=$1 jar=$2
    if [[ ! -f "$jars/$jar" ]]; then
        mkdir -p "$jars"
        curl --fail --silent --show-error --location --output "$jars/$jar.part" \
            "https://repo1.maven.org/maven2/$path/$jar"
        mv "$jars/$jar.part" "$jars/$jar"
    fi
}

fetch "org/apache/kafka/kafka-clients/$kafka_version" "kafka-clients-$kafka_version.jar"
fetch "org/slf4j/slf4j-api/$slf4j_version" "slf4j-api-$slf4j_version.jar"

mkdir -p "$(dirname "$output")"
if ! java -cp "$jars/kafka-clients-$kafka_version.jar:$jars/slf4j-api-$slf4j_version.jar" \
    "$here/AssignorOracle.java" <"$here/cases.txt" >"$output.part" 2>"$log"; then
    echo "run.sh: AssignorOracle failed; the end of $log follows" >&2
    tail -n 20 "$log" >&2
    rm -f "$output.part"
    exit 1
fi

mv "$output.part" "$output"
echo "wrote $output ($(grep -c '^case ' "$output") cases, $(grep -c '^failed$' "$output") on which Kafka threw)"
