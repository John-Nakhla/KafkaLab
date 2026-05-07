package latency;

import common.KafkaConfig;
import org.apache.kafka.clients.producer.*;

public class LatencyProducer {

    public static void main(String[] args) throws Exception {

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(KafkaConfig.producerProps());

        for (int i = 0; i < 10000; i++) {

            String msg =
                    System.currentTimeMillis()
                            + "|"
                            + "A".repeat(1000);

            producer.send(
                    new ProducerRecord<>(
                            KafkaConfig.TOPIC,
                            msg)
            ).get();
        }

        producer.close();
    }
}