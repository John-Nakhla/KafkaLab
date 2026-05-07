package latency;

import common.KafkaConfig;
import org.apache.kafka.clients.consumer.*;

import java.time.Duration;
import java.util.*;

public class LatencyConsumer {

    public static void main(String[] args) {

        KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(KafkaConfig.consumerProps());

        consumer.subscribe(
                Collections.singleton(KafkaConfig.TOPIC));

        List<Long> latencies = new ArrayList<>();

        int count = 0;

        while (count < 10000) {

            ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(100));

            for (ConsumerRecord<String, String> record : records) {

                long now = System.currentTimeMillis();

                String[] parts =
                        record.value().split("\\|", 2);

                long sent =
                        Long.parseLong(parts[0]);

                latencies.add(now - sent);

                count++;
            }
        }

        Collections.sort(latencies);

        long median =
                latencies.get(latencies.size() / 2);

        System.out.println(
                "Median Latency = "
                        + median
                        + " ms");

        consumer.close();
    }
}