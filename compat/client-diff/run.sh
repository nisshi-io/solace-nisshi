#!/usr/bin/env bash
# Runs each client-diff scenario with Apache Kafka 3.9.1's Java consumer, with
# nisshi_client::Consumer, with rust-rdkafka over librdkafka and with nisshi-rdkafka, each behind a
# recording `nisshi proxy`, against a target broker, and compares the runs with `client-diff diff`
# (the crate in tool/). README.md describes the scenarios, the runs and the output.
#
# Usage: run.sh kafka|nisshi [SCENARIO.txt ...]   (default: every file in scenarios/)
#        run.sh build-librdkafka                   (only builds the librdkafka driver)
#
# Needs: docker, python3, curl, and a built ./target/debug/nisshi, ./target/debug/client-diff and
#        host drivers that drivers.json names (`just compat-client-diff` builds them).
# Env:   RUNS           comma-separated runs of drivers.json to run (default: every run), such as
#                       java,rust,mixed,mixed-swapped
#        BROKER_HOST    address of this machine as a docker container sees it (default 127.0.0.1
#                       on Linux, where the container shares the host network; 192.168.5.2
#                       elsewhere, colima; on Docker Desktop use host.docker.internal)
#        PROXY_BIND     address that the Java driver's proxy listens on (default 127.0.0.1; a
#                       container reaches it through BROKER_HOST under colima and on Linux)
#        STORAGE_ENGINE storage engine URL of the Nisshi broker (default memory://)
#        RUN_SECONDS    seconds allowed for one run of one scenario (default 300)
set -euo pipefail
umask 077

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
kafka_version=3.9.1
slf4j_version=1.7.36
kafka_image="apache/kafka:$kafka_version@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed"
java_image="eclipse-temurin:17-jdk@sha256:7a0b2bc7e1372bb05ee361fb79e8a9e822df47343b8716253b3bbaa75060653e"
# Builds rust-rdkafka's bundled librdkafka with its configure script and make, and runs the
# driver that links it.
rust_image="rust:1.98-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546"
# The toolchain that the image holds. Without it, rustup reads the worktree's rust-toolchain.toml
# and downloads another toolchain into the container on every build.
rust_image_toolchain=1.98.1
target=${1:-}
if [[ "$target" != kafka && "$target" != nisshi && "$target" != build-librdkafka ]]; then
    echo "usage: run.sh kafka|nisshi [SCENARIO.txt ...] | run.sh build-librdkafka" >&2
    exit 2
fi
shift

jars="$root/target/compat/client-diff"
classes="$jars/driver-classes"
results="$jars/$target"
storage_engine=${STORAGE_ENGINE:-memory://}
run_seconds=${RUN_SECONDS:-300}
proxy_bind=${PROXY_BIND:-127.0.0.1}

# Each worktree gets container names of its own, and free ports, so that two runs on one
# machine don't stop each other's containers or share a port.
instance=$(printf '%s' "$root" | cksum | cut -d' ' -f1)
kafka_container="nisshi-client-diff-kafka-$instance"
java_container="nisshi-client-diff-java-$instance"
other_container="nisshi-client-diff-other-$instance"
read -r broker_port java_proxy_port host_proxy_port < <(python3 -I -c '
import socket
sockets = [socket.socket() for _ in range(3)]
for s in sockets:
    s.bind(("127.0.0.1", 0))
print(*(s.getsockname()[1] for s in sockets))
')

# The rust containers run as this user on every platform, so that this script can remove the files
# that they write into the worktree.
container_user=(--user "$(id -u):$(id -g)" -e HOME=/tmp)
docker_network=()
if [[ "$(uname)" == Linux ]]; then
    broker_host=${BROKER_HOST:-127.0.0.1}
    # The container shares the host network, and runs as this user so that this script can remove
    # the files that it writes into the worktree.
    docker_network=(--network host --user "$(id -u):$(id -g)" -e HOME=/tmp)
else
    broker_host=${BROKER_HOST:-192.168.5.2}
fi

for tool in docker python3 curl; do
    if ! command -v "$tool" >/dev/null; then
        echo "run.sh: needs $tool on the PATH" >&2
        exit 1
    fi
done

# drivers.json names each run's driver and whether a run mixes it with Java consumers, and each
# driver's place (a container, or this machine) and binary. `client-diff diff` reads the
# drivers' traits from the same table.
run_names=() run_drivers=() run_mixes=()
driver_names=() driver_places=() driver_binaries=()
while read -r kind name driver mix place binary; do
    if [[ "$kind" == run ]]; then
        run_names+=("$name") run_drivers+=("$driver") run_mixes+=("$mix")
    else
        driver_names+=("$name") driver_places+=("$place") driver_binaries+=("$binary")
    fi
done < <(python3 -I - "$here/drivers.json" "${RUNS:-}" <<'PYTHON'
import json, sys
table = json.load(open(sys.argv[1], encoding="utf-8"))
wanted = [name for name in sys.argv[2].split(",") if name] or list(table["runs"])
unknown = [name for name in wanted if name not in table["runs"]]
if unknown:
    sys.exit(f"run.sh: RUNS names no run {', '.join(unknown)}; the runs: {', '.join(table['runs'])}")
for name, run in table["runs"].items():
    if name in wanted:
        print("run", name, run["driver"], run["mixed"] or "-", "-", "-")
for name, driver in table["drivers"].items():
    print("driver", name, "-", "-", driver["place"], driver["binary"] or "-")
PYTHON
)
if ((${#run_names[@]} == 0)) && [[ "$target" != build-librdkafka ]]; then
    echo "run.sh: RUNS selects no run" >&2
    exit 2
fi

# Prints field $2 (place or binary) of driver $1.
driver_field() {
    local i
    for ((i = 0; i < ${#driver_names[@]}; i++)); do
        if [[ "${driver_names[$i]}" == "$1" ]]; then
            [[ "$2" == place ]] && echo "${driver_places[$i]}" || echo "${driver_binaries[$i]}"
            return 0
        fi
    done
    echo "run.sh: drivers.json has no driver $1" >&2
    return 1
}

# Returns whether a selected run uses driver $1.
uses_driver() {
    local driver
    for driver in ${run_drivers[@]+"${run_drivers[@]}"}; do
        [[ "$driver" == "$1" ]] && return 0
    done
    return 1
}

if [[ "$target" != build-librdkafka ]]; then
    needed=("$root/target/debug/nisshi" "$root/target/debug/client-diff")
    for driver in rust nisshi-rdkafka; do
        uses_driver "$driver" && needed+=("$root/$(driver_field "$driver" binary)")
    done
    for binary in "${needed[@]}"; do
        if [[ ! -x "$binary" ]]; then
            echo "run.sh: needs $binary; run \`just compat-client-diff $target\`" >&2
            exit 1
        fi
    done
fi

complete=(--complete)
if (($# > 0)); then
    scenarios=("$@")
    complete=()
else
    scenarios=("$here"/scenarios/*.txt)
fi

# Fetches a jar from Maven Central, and fails unless it has the SHA-256 that this script pins.
fetch() {
    local path=$1 jar=$2 sha256=$3
    if [[ ! -f "$jars/$jar" ]]; then
        mkdir -p "$jars"
        curl --fail --silent --show-error --location --output "$jars/$jar.part" \
            "https://repo1.maven.org/maven2/$path/$jar"
        mv "$jars/$jar.part" "$jars/$jar"
    fi
    if ! python3 -I -c 'import hashlib, sys
digest = hashlib.sha256(open(sys.argv[1], "rb").read()).hexdigest()
sys.exit(digest != sys.argv[2])' "$jars/$jar" "$sha256"; then
        echo "run.sh: $jars/$jar does not have the pinned SHA-256 $sha256; remove it to fetch it again" >&2
        exit 1
    fi
}

# Builds the librdkafka driver in the rust image: a Cargo workspace of its own, so that rdkafka and
# the C toolchain stay out of Nisshi's. The container sees only the driver's source, read-only,
# and the target folder and Cargo downloads, which stay between runs, so only the first build
# compiles librdkafka.
librdkafka_target="$jars/driver-rdkafka"
build_librdkafka() {
    local source="$here/driver-rdkafka"
    mkdir -p "$librdkafka_target" "$jars/cargo-home"
    local cargo=(docker run --rm ${docker_network[@]+"${docker_network[@]}"} "${container_user[@]}"
        -v "$source:$source:ro" -v "$librdkafka_target:$librdkafka_target"
        -v "$jars/cargo-home:$jars/cargo-home" -w "$source"
        -e CARGO_HOME="$jars/cargo-home" -e CARGO_TARGET_DIR="$librdkafka_target"
        -e RUSTUP_TOOLCHAIN="$rust_image_toolchain" "$rust_image" cargo)
    if ! timeout 600 "${cargo[@]}" fetch --locked || ! timeout 900 "${cargo[@]}" build --locked; then
        echo "run.sh: librdkafka driver build failed (not a client difference). To build it alone:" \
            "./compat/client-diff/run.sh build-librdkafka; to start over, remove" \
            "$librdkafka_target and $jars/cargo-home" >&2
        exit 1
    fi
}

if [[ "$target" == build-librdkafka ]]; then
    if ! docker image inspect "$rust_image" >/dev/null 2>&1; then
        timeout 600 docker pull --quiet "$rust_image" >/dev/null
    fi
    build_librdkafka
    exit 0
fi

fetch "org/apache/kafka/kafka-clients/$kafka_version" "kafka-clients-$kafka_version.jar" \
    7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9
fetch "org/slf4j/slf4j-api/$slf4j_version" "slf4j-api-$slf4j_version.jar" \
    d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0
classpath="$classes:$jars/kafka-clients-$kafka_version.jar:$jars/slf4j-api-$slf4j_version.jar"

# A pull that hangs would otherwise look like a broker that never starts.
images=("$java_image")
uses_driver librdkafka && images+=("$rust_image")
[[ "$target" == kafka ]] && images+=("$kafka_image")
for image in "${images[@]}"; do
    if ! docker image inspect "$image" >/dev/null 2>&1; then
        timeout 600 docker pull --quiet "$image" >/dev/null
    fi
done

rm -rf "$classes"
mkdir -p "$classes"
docker run --rm ${docker_network[@]+"${docker_network[@]}"} -v "$root:$root" -w "$root" "$java_image" \
    javac -nowarn -cp "$classpath" -d "$classes" "$here/driver/ScenarioDriver.java"
uses_driver librdkafka && build_librdkafka

# Waits until something listens on 127.0.0.1:$1, for at most $2 seconds.
wait_for_port() {
    local port=$1 seconds=$2
    for ((i = 0; i < seconds * 10; i++)); do
        if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
            return 0
        fi
        sleep 0.1
    done
    echo "run.sh: nothing listens on port $port after ${seconds}s" >&2
    return 1
}

broker_pid=
proxy_pids=()
# Stops the proxies with SIGTERM, on which each writes its queued lines, and waits for them.
stop_proxies() {
    for pid in ${proxy_pids[@]+"${proxy_pids[@]}"}; do
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    proxy_pids=()
}
stop_all() {
    stop_proxies
    docker rm -f "$java_container" "$other_container" >/dev/null 2>&1 || true
    if [[ -n "$broker_pid" ]]; then
        kill "$broker_pid" 2>/dev/null || true
        wait "$broker_pid" 2>/dev/null || true
    fi
    if docker container inspect "$kafka_container" >/dev/null 2>&1; then
        docker logs "$kafka_container" >"$results/broker.log" 2>&1 || true
        docker rm -f "$kafka_container" >/dev/null 2>&1 || true
    fi
}
trap stop_all EXIT

rm -rf "$results"
mkdir -p "$results"

docker rm -f "$kafka_container" >/dev/null 2>&1 || true
if [[ "$target" == kafka ]]; then
    docker run -d --name "$kafka_container" -p "127.0.0.1:$broker_port:$broker_port" \
        -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
        -e KAFKA_LISTENERS="PLAINTEXT://:$broker_port,CONTROLLER://:19093" \
        -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://127.0.0.1:$broker_port" \
        -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
        -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
        -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:19093 \
        -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
        -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
        -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
        "$kafka_image" >/dev/null
    ready=
    for ((i = 0; i < 120; i++)); do
        if grep -q 'Kafka Server started' < <(docker logs "$kafka_container" 2>&1); then
            ready=1
            break
        fi
        sleep 0.5
    done
    if [[ -z "$ready" ]]; then
        echo "run.sh: Kafka did not start in 60s; the end of its log follows" >&2
        docker logs "$kafka_container" 2>&1 | tail -n 30 >&2
        exit 1
    fi
else
    "$root/target/debug/nisshi" broker --storage-engine="$storage_engine" \
        --listener-url="tcp://127.0.0.1:$broker_port" \
        --advertised-listener-url="tcp://127.0.0.1:$broker_port" >"$results/broker.log" 2>&1 &
    broker_pid=$!
fi
wait_for_port "$broker_port" 60

# Starts the proxies of one run: the Java driver, in a container, connects to one, and the Rust
# driver, on this machine, to the other, because each advertises an address that only its own
# side reaches.
start_proxies() {
    local out=$1
    "$root/target/debug/nisshi" proxy --listener-url="tcp://$proxy_bind:$java_proxy_port" \
        --advertised-listener-url="tcp://$broker_host:$java_proxy_port" \
        --origin-url="tcp://127.0.0.1:$broker_port" --record="$out/trace-java.jsonl" \
        >"$out/proxy-java.log" 2>&1 &
    proxy_pids+=($!)
    "$root/target/debug/nisshi" proxy --listener-url="tcp://127.0.0.1:$host_proxy_port" \
        --advertised-listener-url="tcp://127.0.0.1:$host_proxy_port" \
        --origin-url="tcp://127.0.0.1:$broker_port" --record="$out/trace-host.jsonl" \
        >"$out/proxy-host.log" 2>&1 &
    proxy_pids+=($!)
    wait_for_port "$java_proxy_port" 10
    wait_for_port "$host_proxy_port" 10
}

# A container that can't reach the Java driver's proxy would make every run wait for its
# timeout, so a probe checks the address first.
probe="$jars/$target-probe"
rm -rf "$probe"
mkdir -p "$probe"
start_proxies "$probe"
if ! docker run --rm ${docker_network[@]+"${docker_network[@]}"} "$java_image" \
    timeout 5 bash -c "</dev/tcp/$broker_host/$java_proxy_port" 2>/dev/null; then
    echo "run.sh: a container can't reach this machine at $broker_host:$java_proxy_port." >&2
    echo "run.sh: set BROKER_HOST to this machine's address as a container sees it" \
        "(Docker Desktop: host.docker.internal; colima: 192.168.5.2), or PROXY_BIND to an address" \
        "that the container reaches." >&2
    exit 1
fi
stop_proxies

# Runs one scenario once: the actors in $java_actors with the Java driver, and those in
# $other_actors with $other_driver, at once. A driver in a container connects to the containers'
# proxy, and one on this machine to the other, because each proxy advertises an address that only
# its own side reaches.
run_once() {
    local scenario=$1 out=$2
    local suffix="r$RANDOM$RANDOM"
    rm -rf "$out"
    mkdir -p "$out"
    echo "$suffix" >"$out/suffix"
    echo "${consumers[*]}" >"$out/consumers"
    start_proxies "$out"

    local java_pid='' other_pid=''
    if ((${#java_actors[@]} > 0)); then
        # `timeout` stops the docker client and not the container, so the container is removed by
        # name.
        timeout "$run_seconds" docker run --rm --name "$java_container" ${docker_network[@]+"${docker_network[@]}"} \
            -v "$root:$root" -w "$root" "$java_image" \
            java -cp "$classpath" ScenarioDriver "$scenario" "$broker_host:$java_proxy_port" "$suffix" \
            "$out/barriers" "${java_actors[@]}" >"$out/events-java.jsonl" 2>"$out/java.log" &
        java_pid=$!
    fi
    if ((${#other_actors[@]} > 0)); then
        local binary place
        binary="$root/$(driver_field "$other_driver" binary)"
        place=$(driver_field "$other_driver" place)
        if [[ "$place" == host ]]; then
            timeout "$run_seconds" "$binary" "$scenario" \
                "127.0.0.1:$host_proxy_port" "$suffix" "$out/barriers" "${other_actors[@]}" \
                >"$out/events-$other_driver.jsonl" 2>"$out/$other_driver.log" &
        else
            # The driver is a Linux binary, so it runs in the image that built it. The container
            # sees this script's results and the scenario's folder.
            local scenarios_dir
            scenarios_dir=$(dirname "$scenario")
            timeout "$run_seconds" docker run --rm --name "$other_container" \
                ${docker_network[@]+"${docker_network[@]}"} "${container_user[@]}" \
                -v "$jars:$jars" -v "$scenarios_dir:$scenarios_dir:ro" "$rust_image" \
                "$binary" "$scenario" "$broker_host:$java_proxy_port" "$suffix" \
                "$out/barriers" "${other_actors[@]}" \
                >"$out/events-$other_driver.jsonl" 2>"$out/$other_driver.log" &
        fi
        other_pid=$!
    fi

    # Each driver's exit status: `client-diff diff` names 124 a timeout and 125 a container that did not
    # start.
    : >"$out/status"
    if [[ -n "$java_pid" ]]; then
        local status=0
        wait "$java_pid" || status=$?
        echo "java $status" >>"$out/status"
    fi
    if [[ -n "$other_pid" ]]; then
        local status=0
        wait "$other_pid" || status=$?
        echo "$other_driver $status" >>"$out/status"
    fi
    docker rm -f "$java_container" "$other_container" >/dev/null 2>&1 || true
    stop_proxies
    cat "$out"/events-*.jsonl >"$out/events.jsonl"
}

# The first group on a fresh broker waits for the broker to create its offsets topic, and a
# warm-up run takes that wait, so that no scenario's trace depends on its place in the order.
warm_up="$jars/$target-warm-up.txt"
cat >"$warm_up" <<'EOF'
producer p
consumer m1 group.id=warm-up auto.offset.reset=earliest
p topic warm-up 1
p produce warm-up 0 1
p barrier produced
m1 barrier produced
m1 start
m1 subscribe warm-up
m1 poll records=1
m1 commit-sync
m1 close
EOF
consumers=(m1)
java_actors=(p m1)
other_actors=()
other_driver=rust
run_once "$warm_up" "$jars/$target-warm-up"
if grep -qv ' 0$' "$jars/$target-warm-up/status"; then
    echo "run.sh: the warm-up run failed; see $jars/$target-warm-up/java.log and" \
        "$jars/$target-warm-up/proxy-java.log" >&2
    exit 1
fi

for scenario in "${scenarios[@]}"; do
    # A driver in a container reads the scenario at the same absolute path.
    scenario="$(cd "$(dirname "$scenario")" && pwd)/$(basename "$scenario")"
    name=$(basename "$scenario" .txt)
    mkdir -p "$results/$name"
    cp "$scenario" "$results/$name/scenario.txt"

    # `#! skip TARGET | SECTION: ROW` skips the scenario on TARGET, for the FINDINGS row.
    skip=$(sed -n "s/^#! skip $target | //p" "$scenario")
    if [[ -n "$skip" ]]; then
        echo "run.sh: $target $name skipped: $skip"
        echo "$skip" >"$results/$name/skipped"
        continue
    fi

    producers=()
    consumers=()
    while read -r kind actor _; do
        if [[ "$kind" == producer ]]; then
            producers+=("$actor")
        elif [[ "$kind" == consumer ]]; then
            consumers+=("$actor")
        fi
    done <"$scenario"

    mixed_scenario=
    grep -q '^#! mixed' "$scenario" && mixed_scenario=1
    for ((r = 0; r < ${#run_names[@]}; r++)); do
        run=${run_names[$r]} mix=${run_mixes[$r]}
        [[ "$mix" != - && -z "$mixed_scenario" ]] && continue
        # `#! skip-run RUN | SECTION: ROW` skips the run RUN, for the FINDINGS row.
        skip=$(sed -n "s/^#! skip-run $run | //p" "$scenario")
        if [[ -n "$skip" ]]; then
            echo "run.sh: $target $name $run skipped: $skip"
            echo "$skip" >"$results/$name/$run.skipped"
            continue
        fi
        echo "run.sh: $target $name $run"
        java_actors=(${producers[@]+"${producers[@]}"})
        other_actors=()
        other_driver=${run_drivers[$r]}
        for ((i = 0; i < ${#consumers[@]}; i++)); do
            # In a `java-leads` run the first consumer, which leads the group, and every other one
            # after it are Java consumers; in an `other-leads` run, the second and every other one.
            if [[ "$other_driver" == java || ("$mix" == java-leads && $((i % 2)) == 0) ||
                ("$mix" == other-leads && $((i % 2)) == 1) ]]; then
                java_actors+=("${consumers[$i]}")
            else
                other_actors+=("${consumers[$i]}")
            fi
        done
        run_once "$scenario" "$results/$name/$run"
    done
done

# A run against Kafka writes report.txt only after its last scenario, so a run that stopped part
# way is no baseline.
baseline=()
if [[ "$target" == nisshi ]]; then
    if [[ -f "$jars/kafka/report.txt" ]]; then
        baseline=("$jars/kafka")
    else
        echo "run.sh: no Kafka baseline in $jars/kafka; run \`just compat-client-diff kafka\` first" >&2
    fi
fi
"$root/target/debug/client-diff" diff ${complete[@]+"${complete[@]}"} --drivers "$here/drivers.json" \
    "$results" "$here/expected-diffs.txt" "$here/FINDINGS.md" ${baseline[@]+"${baseline[@]}"}
