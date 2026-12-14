// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/**
 * Runs the actors of a client-diff scenario with Apache Kafka's Java clients, and prints what
 * each consumer sees as JSON lines.
 *
 * Usage: ScenarioDriver SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR ACTOR...
 *
 * Each actor runs in a thread of its own. SUFFIX makes the topic, group, instance and
 * transactional names of one run unique on a broker that keeps the topics of earlier runs; the
 * output names them without it. README.md, next to this folder, describes the scenario format
 * and the output, which the Rust driver (nisshi-client/examples/consumer_scenario.rs) shares.
 */
public class ScenarioDriver {
    static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    static final Duration BARRIER_TIMEOUT = Duration.ofSeconds(120);
    static final Set<String> SUFFIXED_CONFIGS =
        Set.of("group.id", "group.instance.id", "transactional.id");
    /**
     * The settings that the driver sets for each client: a scenario that changed them would
     * bypass the recording proxy, or hide a consumer's requests from the comparison.
     */
    static final Set<String> RESERVED_CONFIGS = Set.of("bootstrap.servers", "client.id");
    /**
     * The form of an actor's or a barrier's name. A barrier file is named `BARRIER.ACTOR`, so a
     * name of this form keeps the file in the barrier folder and names one pair.
     */
    static final java.util.regex.Pattern NAME = java.util.regex.Pattern.compile("[a-z0-9_-]+");

    record Actor(String kind, String name, Map<String, String> config, List<List<String>> steps) {}

    static String bootstrap;
    static String suffix;
    static Path barriers;
    static Map<String, Actor> actors = new LinkedHashMap<>();
    static Map<String, List<String>> barrierParties = new HashMap<>();

    public static void main(String[] args) throws Exception {
        if (args.length < 5) {
            System.err.println("usage: ScenarioDriver SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR ACTOR...");
            System.exit(2);
        }
        bootstrap = args[1];
        suffix = args[2];
        barriers = Path.of(args[3]);
        parse(Files.readAllLines(Path.of(args[0]), StandardCharsets.UTF_8));

        List<Thread> threads = new ArrayList<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        for (int i = 4; i < args.length; i++) {
            Actor actor = actors.get(args[i]);
            if (actor == null) {
                throw new IllegalArgumentException("no actor " + args[i] + " in " + args[0]);
            }
            Thread thread = new Thread(() -> {
                try {
                    if (actor.kind.equals("producer")) {
                        new ProducerActor(actor).run();
                    } else {
                        new ConsumerActor(actor).run();
                    }
                } catch (Throwable t) {
                    t.printStackTrace();
                    failure.compareAndSet(null, t);
                    markFailed();
                }
            }, actor.name);
            thread.start();
            threads.add(thread);
        }
        for (Thread thread : threads) {
            thread.join();
        }
        System.out.flush();
        System.exit(failure.get() == null ? 0 : 1);
    }

    /** A scenario that can't go on: a barrier that timed out, or a poll that did not hold. */
    static class ScenarioFailure extends Exception {
        ScenarioFailure(String message) {
            super(message);
        }
    }

    /** What a barrier does while it waits. */
    interface Waiting {
        void run() throws Exception;
    }

    /** Tells every actor, in this process and in the other driver, that an actor failed. */
    static void markFailed() {
        try {
            Files.createDirectories(barriers);
            Files.writeString(barriers.resolve("failed"), "");
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    static void parse(List<String> lines) {
        for (String line : lines) {
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            List<String> words = List.of(trimmed.split("\\s+"));
            if (words.size() < 2) {
                throw new IllegalArgumentException("a line needs an actor and a step: " + line);
            }
            if (words.get(0).equals("consumer") || words.get(0).equals("producer")) {
                checkName("actor", words.get(1), line);
                Map<String, String> config = new LinkedHashMap<>();
                for (String setting : words.subList(2, words.size())) {
                    int equals = setting.indexOf('=');
                    if (equals < 0) {
                        throw new IllegalArgumentException("not key=value: " + setting);
                    }
                    String key = setting.substring(0, equals);
                    if (RESERVED_CONFIGS.contains(key)) {
                        throw new IllegalArgumentException("the driver sets " + key + ": " + line);
                    }
                    config.put(key, setting.substring(equals + 1));
                }
                actors.put(words.get(1), new Actor(words.get(0), words.get(1), config, new ArrayList<>()));
                continue;
            }
            Actor actor = actors.get(words.get(0));
            if (actor == null) {
                throw new IllegalArgumentException("step for an undeclared actor: " + line);
            }
            List<String> step = words.subList(1, words.size());
            actor.steps.add(step);
            if (step.get(0).equals("barrier")) {
                checkName("barrier", step.size() > 1 ? step.get(1) : "", line);
                barrierParties.computeIfAbsent(step.get(1), name -> new ArrayList<>()).add(actor.name);
            }
        }
    }

    static void checkName(String what, String name, String line) {
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("the " + what + " name \"" + name
                + "\" may hold only lowercase ASCII letters, digits, - and _: " + line);
        }
    }

    static String topic(String name) {
        return name + "-" + suffix;
    }

    static String logicalTopic(String topic) {
        return topic.substring(0, topic.length() - suffix.length() - 1);
    }

    /** Returns the client configuration of `actor`, without the driver's own `driver.` options. */
    static Properties properties(Actor actor) {
        Properties properties = new Properties();
        properties.put("bootstrap.servers", bootstrap);
        properties.put("client.id", actor.name);
        actor.config.forEach((key, value) -> {
            if (!key.startsWith("driver.")) {
                properties.put(key, SUFFIXED_CONFIGS.contains(key) ? value + "-" + suffix : value);
            }
        });
        return properties;
    }

    /**
     * Waits until every actor with a step `barrier NAME` reached it, and runs `waiting` between
     * two checks.
     */
    static void barrier(String actor, String name, Waiting waiting) throws Exception {
        Files.createDirectories(barriers);
        Files.writeString(barriers.resolve(name + "." + actor), "");
        long deadline = System.nanoTime() + BARRIER_TIMEOUT.toNanos();
        for (String party : barrierParties.get(name)) {
            while (!Files.exists(barriers.resolve(name + "." + party))) {
                if (Files.exists(barriers.resolve("failed"))) {
                    throw new ScenarioFailure(actor + ": barrier " + name + ": another actor failed");
                }
                if (System.nanoTime() > deadline) {
                    throw new ScenarioFailure(actor + ": barrier " + name + " timed out waiting for " + party);
                }
                waiting.run();
            }
        }
    }

    static void pause() throws InterruptedException {
        Thread.sleep(20);
    }

    static synchronized void emit(String actor, String event, Object... fields) {
        StringBuilder line = new StringBuilder();
        line.append("{\"member\":").append(json(actor)).append(",\"event\":").append(json(event));
        for (int i = 0; i < fields.length; i += 2) {
            line.append(',').append(json(fields[i])).append(':').append(json(fields[i + 1]));
        }
        System.out.println(line.append('}'));
        System.out.flush();
    }

    static String json(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Number || value instanceof Boolean) {
            return value.toString();
        }
        if (value instanceof Map<?, ?> map) {
            StringBuilder out = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (out.length() > 1) {
                    out.append(',');
                }
                out.append(json(entry.getKey().toString())).append(':').append(json(entry.getValue()));
            }
            return out.append('}').toString();
        }
        if (value instanceof Collection<?> list) {
            StringBuilder out = new StringBuilder("[");
            for (Object item : list) {
                if (out.length() > 1) {
                    out.append(',');
                }
                out.append(json(item));
            }
            return out.append(']').toString();
        }
        StringBuilder out = new StringBuilder("\"");
        for (char c : value.toString().toCharArray()) {
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\n' -> out.append("\\n");
                default -> {
                    // Escapes every character outside printable ASCII, so that the output
                    // doesn't depend on the container's charset.
                    if (c < 0x20 || c > 0x7e) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }

    static String text(byte[] bytes) {
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    static String name(TopicPartition partition) {
        return logicalTopic(partition.topic()) + "-" + partition.partition();
    }

    static List<String> names(Collection<TopicPartition> partitions) {
        TreeSet<String> sorted = new TreeSet<>();
        partitions.forEach(partition -> sorted.add(name(partition)));
        return new ArrayList<>(sorted);
    }

    static TopicPartition partition(String name) {
        int colon = name.lastIndexOf(':');
        return new TopicPartition(topic(name.substring(0, colon)), Integer.parseInt(name.substring(colon + 1)));
    }

    static List<TopicPartition> partitions(String names) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String name : names.split(",")) {
            partitions.add(partition(name));
        }
        return partitions;
    }

    static String error(Throwable error) {
        return error.getClass().getSimpleName();
    }

    static class ProducerActor {
        final Actor actor;
        final Map<String, Integer> produced = new HashMap<>();

        ProducerActor(Actor actor) {
            this.actor = actor;
        }

        void run() throws Exception {
            Properties properties = properties(actor);
            properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
            properties.put(ProducerConfig.ACKS_CONFIG, "all");
            // The producer sends the records of a step when the step flushes them, so that the
            // records of a small step make one batch, at the same offsets in every run. A step
            // whose records exceed `batch.size` fills a batch, which Kafka sends before the
            // linger ends, so its records span batches.
            properties.put(ProducerConfig.LINGER_MS_CONFIG, "60000");
            boolean transactional = properties.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG);

            try (KafkaProducer<byte[], byte[]> producer = new KafkaProducer<>(properties)) {
                if (transactional) {
                    producer.initTransactions();
                }
                for (List<String> step : actor.steps) {
                    switch (step.get(0)) {
                        case "topic" -> createTopic(step.get(1), Integer.parseInt(step.get(2)));
                        case "produce" -> produce(producer, step);
                        case "barrier" -> barrier(actor.name, step.get(1), ScenarioDriver::pause);
                        case "sleep" -> Thread.sleep(Long.parseLong(step.get(1)));
                        default -> throw new IllegalArgumentException("unknown producer step " + step);
                    }
                }
            }
        }

        void createTopic(String name, int partitions) throws Exception {
            Properties properties = new Properties();
            properties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            properties.put(AdminClientConfig.CLIENT_ID_CONFIG, actor.name + "-admin");
            try (Admin admin = Admin.create(properties)) {
                admin.createTopics(List.of(new NewTopic(topic(name), partitions, (short) 1))).all().get();
            }
        }

        /** Produces `produce TOPIC PARTITION COUNT [commit|abort]` as one batch. */
        void produce(KafkaProducer<byte[], byte[]> producer, List<String> step) throws Exception {
            String name = step.get(1);
            int partition = Integer.parseInt(step.get(2));
            int count = Integer.parseInt(step.get(3));
            String outcome = step.size() > 4 ? step.get(4) : null;
            if (outcome != null) {
                producer.beginTransaction();
            }
            String key = name + "-" + partition;
            List<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>> sent =
                new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int n = produced.merge(key, 1, Integer::sum) - 1;
                ProducerRecord<byte[], byte[]> record = new ProducerRecord<>(topic(name), partition,
                    ("k-" + partition + "-" + n).getBytes(StandardCharsets.UTF_8),
                    ("v-" + name + "-" + partition + "-" + n).getBytes(StandardCharsets.UTF_8));
                record.headers().add("n", Integer.toString(n).getBytes(StandardCharsets.UTF_8));
                sent.add(producer.send(record));
            }
            producer.flush();
            List<Long> offsets = new ArrayList<>();
            for (java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata> future : sent) {
                offsets.add(future.get().offset());
            }
            if ("commit".equals(outcome)) {
                producer.commitTransaction();
            } else if ("abort".equals(outcome)) {
                producer.abortTransaction();
            }
            for (long offset : offsets) {
                ScenarioDriver.emit(actor.name, "produced", "partition", name + "-" + partition,
                    "offset", offset, "transaction", outcome);
            }
        }
    }

    static class ConsumerActor implements ConsumerRebalanceListener {
        final Actor actor;
        KafkaConsumer<byte[], byte[]> consumer;
        long received;

        ConsumerActor(Actor actor) {
            this.actor = actor;
        }

        void emit(String event, Object... fields) {
            ScenarioDriver.emit(actor.name, event, fields);
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            emit("revoked", "partitions", names(partitions));
            // The option commits before the consumer gives up the partitions, so that their next
            // owner starts after the records that this member read.
            if ("true".equals(actor.config.get("driver.commit-on-revoke"))) {
                consumer.commitSync();
                emit("commit", "mode", "on-revoke", "error", null);
            }
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            emit("assigned", "partitions", names(partitions));
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            emit("lost", "partitions", names(partitions));
        }

        void run() throws Exception {
            for (List<String> step : actor.steps) {
                try {
                    step(step);
                } catch (RuntimeException e) {
                    emit("error", "step", step.get(0), "error", error(e));
                }
            }
            if (consumer != null) {
                consumer.close(DEFAULT_TIMEOUT);
                emit("closed");
            }
        }

        void step(List<String> step) throws Exception {
            switch (step.get(0)) {
                case "start" -> {
                    Properties properties = properties(actor);
                    properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                    properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
                    consumer = new KafkaConsumer<>(properties);
                    received = 0;
                    emit("started");
                }
                case "subscribe" -> {
                    List<String> topics = new ArrayList<>();
                    for (String name : step.get(1).split(",")) {
                        topics.add(topic(name));
                    }
                    consumer.subscribe(topics, this);
                }
                case "assign" -> consumer.assign(partitions(step.get(1)));
                case "unsubscribe" -> consumer.unsubscribe();
                case "poll" -> poll(step);
                case "received" -> received(Long.parseLong(step.get(1)));
                case "commit-sync" -> {
                    if (step.size() > 1) {
                        String metadata = commitMetadata(step);
                        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
                        for (String entry : step.get(1).split(",")) {
                            int equals = entry.indexOf('=');
                            offsets.put(partition(entry.substring(0, equals)),
                                new OffsetAndMetadata(Long.parseLong(entry.substring(equals + 1)), metadata));
                        }
                        consumer.commitSync(offsets);
                    } else {
                        consumer.commitSync();
                    }
                    emit("commit", "mode", "sync", "error", null);
                }
                case "commit-async" -> commitAsync();
                case "position" -> {
                    TopicPartition partition = partition(step.get(1));
                    emit("position", "partition", name(partition), "offset", consumer.position(partition));
                }
                case "committed" -> {
                    Map<TopicPartition, OffsetAndMetadata> committed =
                        consumer.committed(new java.util.HashSet<>(partitions(step.get(1))));
                    Map<String, Object> offsets = new TreeMap<>();
                    Map<String, Object> metadata = new TreeMap<>();
                    for (TopicPartition partition : partitions(step.get(1))) {
                        OffsetAndMetadata offset = committed.get(partition);
                        offsets.put(name(partition), offset == null ? null : offset.offset());
                        metadata.put(name(partition), offset == null ? null : offset.metadata());
                    }
                    emit("committed", "offsets", offsets, "metadata", metadata);
                }
                case "seek" -> consumer.seek(partition(step.get(1)), Long.parseLong(step.get(2)));
                case "seek-beginning" -> consumer.seekToBeginning(partitions(step.get(1)));
                case "seek-end" -> consumer.seekToEnd(partitions(step.get(1)));
                case "pause" -> consumer.pause(partitions(step.get(1)));
                case "resume" -> consumer.resume(partitions(step.get(1)));
                case "enforce-rebalance" -> consumer.enforceRebalance();
                case "assignment" -> emit("assignment", "label", step.size() > 1 ? step.get(1) : null,
                    "partitions", names(consumer.assignment()));
                case "close" -> {
                    // The listener runs inside close, and may commit with the consumer.
                    try {
                        consumer.close(DEFAULT_TIMEOUT);
                    } finally {
                        consumer = null;
                    }
                    emit("closed");
                }
                case "barrier" -> {
                    // A member that polls while it waits rejoins when another member joins or
                    // leaves, so the rebalance of the other member ends.
                    boolean polling = step.size() > 2 && step.get(2).equals("poll");
                    barrier(actor.name, step.get(1),
                        polling ? () -> pollOnce(Duration.ofMillis(100)) : ScenarioDriver::pause);
                }
                case "sleep" -> Thread.sleep(Long.parseLong(step.get(1)));
                default -> throw new IllegalArgumentException("unknown consumer step " + step);
            }
        }

        /**
         * Returns the metadata of `commit-sync P=OFFSET[,...] [metadata=TEXT|metadata-bytes=N]`:
         * TEXT, N bytes of `m`, or none, which Kafka's consumer sends as an empty string.
         */
        static String commitMetadata(List<String> step) {
            if (step.size() < 3) {
                return "";
            }
            String option = step.get(2);
            if (option.startsWith("metadata=")) {
                return option.substring("metadata=".length());
            }
            if (option.startsWith("metadata-bytes=")) {
                return "m".repeat(Integer.parseInt(option.substring("metadata-bytes=".length())));
            }
            throw new IllegalArgumentException("unknown commit-sync option " + option);
        }

        /**
         * Polls until the condition of `poll records=N|assigned=N|ms=N|positioned=P,... [timeout=MS]`
         * holds: N records received since start, N partitions assigned, N milliseconds passed, or
         * the position of each partition P known.
         */
        void poll(List<String> step) throws ScenarioFailure {
            String[] condition = step.get(1).split("=");
            long target = condition[0].equals("positioned") ? 0 : Long.parseLong(condition[1]);
            Duration timeout = condition[0].equals("ms") ? Duration.ofMillis(target) : DEFAULT_TIMEOUT;
            if (step.size() > 2 && step.get(2).startsWith("timeout=")) {
                timeout = Duration.ofMillis(Long.parseLong(step.get(2).substring("timeout=".length())));
            }
            long deadline = System.nanoTime() + timeout.toNanos();
            boolean met = false;
            while (true) {
                met = switch (condition[0]) {
                    case "records" -> received >= target;
                    case "assigned" -> consumer.assignment().size() == target;
                    case "positioned" -> positioned(condition[1]);
                    case "ms" -> false;
                    default -> throw new IllegalArgumentException("unknown poll condition " + step);
                };
                long remaining = deadline - System.nanoTime();
                if (met || remaining <= 0) {
                    break;
                }
                pollOnce(Duration.ofNanos(Math.min(remaining, Duration.ofMillis(100).toNanos())));
            }
            emit("poll", "until", step.get(1), "met", condition[0].equals("ms") || met);
            if (!condition[0].equals("ms") && !met) {
                throw new ScenarioFailure(actor.name + ": poll " + step.get(1) + " did not hold");
            }
        }

        /** Fails unless the consumer received exactly `expected` records since start. */
        void received(long expected) throws ScenarioFailure {
            if (received != expected) {
                throw new ScenarioFailure(actor.name + ": received " + received + " records, not " + expected);
            }
        }

        /** Returns whether the consumer knows the position of each partition of `names`. */
        boolean positioned(String names) {
            for (TopicPartition partition : partitions(names)) {
                try {
                    consumer.position(partition, Duration.ZERO);
                } catch (org.apache.kafka.common.errors.TimeoutException e) {
                    return false;
                }
            }
            return true;
        }

        void pollOnce(Duration timeout) {
            ConsumerRecords<byte[], byte[]> records = consumer.poll(timeout);
            for (ConsumerRecord<byte[], byte[]> record : records) {
                List<List<String>> headers = new ArrayList<>();
                for (Header header : record.headers()) {
                    headers.add(java.util.Arrays.asList(header.key(), text(header.value())));
                }
                emit("record", "partition", logicalTopic(record.topic()) + "-" + record.partition(),
                    "offset", record.offset(), "key", text(record.key()), "value", text(record.value()),
                    "headers", headers);
                received++;
            }
        }

        /**
         * Commits without waiting, then polls until Kafka calls the commit's callback, which it
         * does only inside a later call of the consumer.
         */
        void commitAsync() {
            AtomicReference<Object> outcome = new AtomicReference<>();
            consumer.commitAsync((offsets, exception) ->
                outcome.set(exception == null ? "ok" : exception));
            long deadline = System.nanoTime() + DEFAULT_TIMEOUT.toNanos();
            while (outcome.get() == null && System.nanoTime() < deadline) {
                pollOnce(Duration.ofMillis(50));
            }
            Object result = outcome.get();
            emit("commit", "mode", "async", "error",
                result == null ? "TimeoutException" : result instanceof Throwable t ? error(t) : null);
        }
    }
}
