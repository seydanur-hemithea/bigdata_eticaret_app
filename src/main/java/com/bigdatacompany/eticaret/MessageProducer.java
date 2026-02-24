package com.bigdatacompany.eticaret;

import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

import java.util.Properties;

@Component
public class MessageProducer {

    private Producer<String, String> producer;

    @PostConstruct
    public void init() {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "hostnumber:9093"); // dış IP + external port
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        producer = new KafkaProducer<>(config);
    }



    public void send(String json) {
        ProducerRecord<String, String> rec = new ProducerRecord<>("search-analysis-userid", json);
        producer.send(rec);
        producer.flush();
        System.out.println("Kafka'ya gönderildi: " + json);
    }

    public void close() {
        producer.close();
    }
}