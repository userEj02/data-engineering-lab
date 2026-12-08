package lab.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

/**
 * Reads articles from the `articles` topic as part of the consumer group `articles-reader`.
 *
 * Experiments to try:
 *  1. Stop it with Ctrl+C halfway, run the producer again, restart it -> it resumes from its last committed offset.
 *  2. Run two copies at once (two terminals) -> each one gets some of the 3 partitions.
 *  3. Stop one copy -> watch the other take over its partitions (a "rebalance").
 *  4. Change GROUP_ID to a new name -> it reads everything again from the start.
 */
public class ArticleConsumer {

    private static final String TOPIC = "articles";
    private static final String GROUP_ID = "articles-reader";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // new group: start from the beginning
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");   // we commit ourselves after processing

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // Ctrl+C -> wake the consumer up so it can close cleanly and leave the group
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
            }
        }));

        try {
            consumer.subscribe(List.of(TOPIC));
            System.out.println("Waiting for articles... (Ctrl+C to stop)");

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> r : records) {
                    System.out.printf("partition=%d offset=%-4d key=%-10s value=%s%n",
                            r.partition(), r.offset(), r.key(), r.value());
                }
                if (!records.isEmpty()) {
                    consumer.commitSync(); // "I've processed up to here"
                }
            }
        } catch (WakeupException e) {
            // expected on shutdown
        } finally {
            consumer.close();
            System.out.println("Consumer closed.");
        }
    }
}
