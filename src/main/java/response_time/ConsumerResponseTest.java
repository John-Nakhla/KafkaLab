package response_time;

import common.KafkaConfig;
import org.apache.kafka.clients.consumer.*;

import java.time.Duration;
import java.util.*;

public class ConsumerResponseTest {

    public static void main(String[] args) {

        KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(KafkaConfig.consumerProps());

        consumer.subscribe(
                Collections.singleton(KafkaConfig.TOPIC));

        List<Long> times = new ArrayList<>();

        int count = 0;

        while (count < 1000) {

            long start = System.nanoTime();

            ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(100));

            long end = System.nanoTime();

            if (!records.isEmpty()) {

                times.add((end - start) / 1_000_000);

                count += records.count();
            }
        }

        Collections.sort(times);

        long median = times.get(times.size() / 2);

        System.out.println("Median Consume Response Time = "
                + median + " ms");

        consumer.close();
    }
}