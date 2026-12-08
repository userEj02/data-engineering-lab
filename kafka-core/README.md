# kafka-core

A single-node Kafka running in Podman, with a Java producer and consumer for exploring partitions, keys, offsets and consumer groups.

## What's here

| File | What it does |
| --- | --- |
| `src/main/java/lab/kafka/ArticleProducer.java` | Sends 100 fake articles to the `articles` topic, keyed by source name, with `acks=all` and idempotence turned on. Prints the partition and offset of each record. |
| `src/main/java/lab/kafka/ArticleConsumer.java` | Reads articles as part of the `articles-reader` consumer group. Commits offsets manually after each batch and shuts down cleanly on Ctrl+C. |
| `pom.xml` | Maven build: Java 17, `kafka-clients`, `slf4j-simple`. |

## 1. Start Podman (Windows / Mac only)

Podman on Windows and Mac runs containers inside a small VM. Start it once:

```bash
podman machine init      # first time only
podman machine start
```

On Linux, skip this step.

## 2. Run Kafka

The official `apache/kafka` image runs a single-node Kafka in KRaft mode (no ZooKeeper) and listens on `localhost:9092`.

```bash
podman run -d --name kafka -p 9092:9092 docker.io/apache/kafka:4.1.0
```

Check it's up (wait for a line containing `Kafka Server started`):

```bash
podman logs -f kafka
```

Press Ctrl+C to stop following the logs. Kafka keeps running.

Day-to-day commands:

```bash
podman stop kafka     # stop (topics and data are kept)
podman start kafka    # start again
podman rm -f kafka    # delete the container and all its data
```

## 3. Create the topic

```bash
podman exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic articles --partitions 3 --replication-factor 1

podman exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic articles
```

## 4. Quick test with the command-line tools

Terminal 1, the consumer:

```bash
podman exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic articles --from-beginning
```

Terminal 2, the producer. Type a few lines and press Enter after each one:

```bash
podman exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic articles
```

If your lines show up in terminal 1, the setup works.

## 5. Run the Java clients

You need Java 17+ and Maven. From this folder, open two terminals.

Terminal 1, the consumer (start it first):

```bash
mvn -q compile exec:java -Dexec.mainClass=lab.kafka.ArticleConsumer
```

Terminal 2, the producer:

```bash
mvn -q compile exec:java -Dexec.mainClass=lab.kafka.ArticleProducer
```

## 6. See what the consumer group is doing

```bash
podman exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group articles-reader
```

`CURRENT-OFFSET` is how far the group has read. `LOG-END-OFFSET` is the newest message. `LAG` is the gap between them.

## 7. Experiments

| Try this | What to notice |
| --- | --- |
| Run 2 consumers in 2 terminals, then run the producer | The 3 partitions are split between the 2 consumers |
| Stop one consumer | The other one takes over its partitions (a rebalance) |
| Run the producer twice and compare the output | The same key (for example `snowflake`) always goes to the same partition |
| Stop the consumer, run the producer, then check the group's lag (step 6) | Lag goes up while nobody is reading |
| Start the consumer again | It resumes from its last committed offset, with nothing re-read |
| Change `GROUP_ID` in `ArticleConsumer.java` and run it | A new group reads everything again from offset 0 |

## Troubleshooting

- **Image pull fails on a corporate network:** set the proxy in Podman, or pull from an internal registry mirror if there is one.
- **Maven can't download dependencies:** you may need a proxy or an internal mirror in `~/.m2/settings.xml`.
- **`Connection to node -1 could not be established`:** Kafka isn't running (`podman ps`), or on Windows/Mac the Podman machine isn't started.
- **Port 9092 already in use:** stop whatever else is using it. This image's default settings expect port 9092.
