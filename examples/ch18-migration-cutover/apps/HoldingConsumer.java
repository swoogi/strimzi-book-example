import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

/** A teaching consumer that commits a bounded range and then remains an active group member. */
public final class HoldingConsumer {
    public static void main(String[] args) throws Exception {
        int stopBefore = Integer.parseInt(System.getenv().getOrDefault("STOP_BEFORE", "2"));
        Properties properties = new Properties();
        try (var input = Files.newInputStream(Path.of(required("CLIENT_PROPERTIES")))) {
            properties.load(input);
        }
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "shipping");
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        properties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                "org.apache.kafka.common.serialization.StringDeserializer");
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);
        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            running.set(false);
            consumer.wakeup();
        }, "holding-consumer-stop"));
        Map<TopicPartition, OffsetAndMetadata> commits = new HashMap<>();
        try {
            consumer.subscribe(Set.of("orders"));
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() < stopBefore) {
                        System.out.printf("RECORD_PROCESSED key=%s partition=%d offset=%d value=%s%n",
                                record.key(), record.partition(), record.offset(), record.value());
                        commits.put(partition, new OffsetAndMetadata(record.offset() + 1));
                    }
                }
                // tag::ch18-consumer-commit-pause[]
                if (!commits.isEmpty()) {
                    consumer.commitSync(commits, Duration.ofSeconds(20));
                    commits.forEach((partition, offset) -> System.out.printf(
                            "OFFSET_COMMITTED partition=%d next=%d%n",
                            partition.partition(), offset.offset()));
                    commits.clear();
                }
                if (!consumer.assignment().isEmpty()) {
                    boolean complete = consumer.assignment().stream()
                            .allMatch(partition -> {
                        OffsetAndMetadata committed = consumer
                                .committed(
                                        Set.of(partition),
                                        Duration.ofSeconds(10))
                                .get(partition);
                        return committed != null
                                && committed.offset() >= stopBefore;
                            });
                    if (complete
                            && consumer.paused().size()
                            != consumer.assignment().size()) {
                        consumer.pause(consumer.assignment());
                        System.out.printf(
                                "CONSUMER_WAITING committed=%d paused=%s "
                                        + "heartbeat_poll=true%n",
                                stopBefore, consumer.paused());
                    }
                }
                // end::ch18-consumer-commit-pause[]
            }
        } catch (WakeupException expected) {
            if (running.get()) throw expected;
        } finally {
            consumer.close(Duration.ofSeconds(20));
            System.out.println("CONSUMER_STOPPED");
        }
    }

    private static String required(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing environment variable " + name);
        return value;
    }
}
