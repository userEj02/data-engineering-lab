package lab.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Instant;
import java.util.Properties;

/**
 * Sends 100 fake "articles" to the `articles` topic.
 *
 * Things to notice when you run it:
 *  - The key is the source name. Same key -> always the same partition.
 *  - acks=all + idempotence means the broker confirms every write and retries never create duplicates.
 *  - send() is asynchronous; the callback tells you where each record landed.
 */
public class ArticleProducer {

    private static final String TOPIC = "articles";
    private static final String[] SOURCES = {"confluent", "databricks", "snowflake", "streamsets", "iceberg"};

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10"); // wait up to 10 ms to batch records together

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 100; i++) {
                String source = SOURCES[i % SOURCES.length];
                String json = String.format(
                        "{\"id\":%d,\"source\":\"%s\",\"title\":\"Release note %d from %s\",\"publishedAt\":\"%s\"}",
                        i, source, i, source, Instant.now());

                ProducerRecord<String, String> record = new ProducerRecord<>(TOPIC, source, json);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Send failed: " + exception.getMessage());
                    } else {
                        System.out.printf("key=%-10s -> partition=%d offset=%d%n",
                                source, metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush(); // make sure everything is sent before closing
        }
        System.out.println("Done: 100 articles sent.");
    }
}
