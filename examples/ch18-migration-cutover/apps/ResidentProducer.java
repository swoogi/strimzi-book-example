import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;

/** A deterministic teaching producer that keeps its Kafka producer open between two batches. */
public final class ResidentProducer {
    private static final String TOPIC = "orders";
    private final Properties properties;
    private final KafkaProducer<String, String> producer;
    private final CountDownLatch stopped = new CountDownLatch(1);
    private final AtomicBoolean readyForStopBatch = new AtomicBoolean(false);

    private ResidentProducer(Properties properties) {
        this.properties = properties;
        this.producer = new KafkaProducer<>(properties);
    }

    private Map<Integer, Long> endOffsets() {
        Properties consumerProperties = new Properties();
        consumerProperties.putAll(properties);
        consumerProperties.remove("acks");
        consumerProperties.remove("enable.idempotence");
        consumerProperties.setProperty("group.id", "resident-producer-observer-" + System.nanoTime());
        consumerProperties.setProperty("enable.auto.commit", "false");
        consumerProperties.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProperties.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProperties)) {
            List<TopicPartition> partitions = List.of(
                    new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1), new TopicPartition(TOPIC, 2));
            Map<TopicPartition, Long> raw = consumer.endOffsets(partitions, Duration.ofSeconds(20));
            Map<Integer, Long> result = new HashMap<>();
            raw.forEach((partition, offset) -> result.put(partition.partition(), offset));
            return result;
        }
    }

    private static boolean allAt(Map<Integer, Long> ends, long expected) {
        return ends.size() == 3 && ends.values().stream().allMatch(offset -> offset == expected);
    }

    private void writeBatch(String label, Path path, long before, long after) throws Exception {
        Map<Integer, Long> observedBefore = endOffsets();
        if (allAt(observedBefore, after)) {
            System.out.printf("BATCH_ALREADY_ACKNOWLEDGED label=%s ends=%s%n", label, observedBefore);
            return;
        }
        if (!allAt(observedBefore, before)) {
            throw new IllegalStateException("Refusing batch " + label + ": expected ends " + before
                    + " or " + after + ", observed " + observedBefore);
        }
        // tag::ch18-producer-batch[]
        for (String line : Files.readAllLines(path)) {
            int separator = line.indexOf(':');
            if (separator < 1) {
                throw new IOException(
                        "Invalid keyed JSON line in " + path);
            }
            String key = line.substring(0, separator);
            String value = line.substring(separator + 1);
            RecordMetadata metadata = producer
                    .send(new ProducerRecord<>(TOPIC, key, value))
                    .get(30, TimeUnit.SECONDS);
            System.out.printf(
                    "RECORD_ACK label=%s key=%s partition=%d "
                            + "offset=%d value=%s%n",
                    label, key, metadata.partition(),
                    metadata.offset(), value);
        }
        producer.flush();
        Map<Integer, Long> observedAfter = endOffsets();
        if (!allAt(observedAfter, after)) {
            throw new IllegalStateException(
                    "Batch " + label + " did not reach expected ends "
                            + after + "; observed " + observedAfter);
        }
        System.out.printf(
                "BATCH_ACKNOWLEDGED label=%s ends=%s%n",
                label, observedAfter);
        // end::ch18-producer-batch[]
    }

    private void stop() {
        try {
            if (readyForStopBatch.compareAndSet(true, false))
                System.out.println("STOP_BATCH_SKIPPED approval=false");
        } catch (Exception error) {
            System.err.println("STOP_BATCH_FAILED " + error);
        } finally {
            producer.close(Duration.ofSeconds(20));
            stopped.countDown();
        }
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing environment variable " + name);
        return value;
    }

    public static void main(String[] args) throws Exception {
        Properties properties = new Properties();
        try (var input = Files.newInputStream(Path.of(required("CLIENT_PROPERTIES")))) {
            properties.load(input);
        }
        properties.setProperty("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.setProperty("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        properties.setProperty("acks", "all");
        properties.setProperty("enable.idempotence", "true");
        ResidentProducer application = new ResidentProducer(properties);
        Runtime.getRuntime().addShutdownHook(new Thread(application::stop, "resident-producer-stop"));
        application.writeBatch("start", Path.of(required("START_FILE")), Long.parseLong(required("START_BEFORE")),
                Long.parseLong(required("START_AFTER")));
        application.readyForStopBatch.set(true);
        System.out.println("PRODUCER_WAITING kafka_producer_open=true stop_batch_approved=false");
        Path approval = Path.of(required("STOP_APPROVAL_FILE"));
        while (!Files.isRegularFile(approval)) Thread.sleep(500);
        application.writeBatch("stop", Path.of(required("STOP_FILE")), Long.parseLong(required("STOP_BEFORE")),
                Long.parseLong(required("STOP_AFTER")));
        application.readyForStopBatch.set(false);
        System.out.println("STOP_BATCH_READY_TO_TERMINATE");
        application.stopped.await();
    }
}
