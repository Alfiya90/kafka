package com.example.springbootkafkatutorial.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducer {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaProducer.class);
    private KafkaTemplate kafkaTemplate;

    public KafkaProducer(KafkaTemplate kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void kafkaSend(String message) {
        LOGGER.info(String.format("Message send: %s", message));
        kafkaTemplate.send("javaguides", message);
    }

    public void kafkaSendCamunda(String message) {
        LOGGER.info(String.format("Message send: %s", message));
        kafkaTemplate.send("camundaTopic", message);
    }

}
