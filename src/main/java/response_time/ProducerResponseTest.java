package response_time;

import common.KafkaConfig;
import org.apache.kafka.clients.producer.*;

import java.util.*;

public class ProducerResponseTest {

    public static void main(String[] args) throws Exception {

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(KafkaConfig.producerProps());

        List<Long> times = new ArrayList<>();

        String message = "A".repeat(1024);

        for (int i = 0; i < 1000; i++) {

            long start = System.nanoTime();

            producer.send(
                    new ProducerRecord<>(
                            KafkaConfig.TOPIC,
                            message)
            ).get();

            long end = System.nanoTime();

            times.add((end - start) / 1_000_000);
        }

        Collections.sort(times);

        long median = times.get(times.size() / 2);

        System.out.println("Median Produce Response Time = "
                + median + " ms");

        producer.close();
    }
}