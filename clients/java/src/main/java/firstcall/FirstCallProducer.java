package firstcall;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

/** The real client under observation: one record, produced through the wire tap. */
public final class FirstCallProducer {
    public static void main(String[] args) throws Exception {
        String bootstrap = args.length > 0 ? args[0] : "localhost:19092";
        String topic = args.length > 1 ? args[1] : "first-call";
        Properties p = new Properties();
        p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        p.put(ProducerConfig.CLIENT_ID_CONFIG, "first-call-demo");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(p)) {
            long start = System.nanoTime();
            RecordMetadata md = producer.send(new ProducerRecord<>(topic, "k", "hello, broker")).get();
            System.out.printf("ACK topic=%s partition=%d offset=%d after %d ms%n",
                    md.topic(), md.partition(), md.offset(), (System.nanoTime() - start) / 1_000_000);
        }
    }
}
