package com.example.springbootkafkatutorial.kafka;

import com.example.core.User;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.protocol.types.Field;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;


@Service
public class KafkaJsonProducer {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaJsonProducer.class);

    KafkaTemplate<String, User> kafkaTemplate;

    public KafkaJsonProducer(KafkaTemplate<String, User> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendMessage(User data) {

        String key = UUID.randomUUID().toString();
        Message<User> message = MessageBuilder.withPayload(data)
                .setHeader(KafkaHeaders.TOPIC, "javaguides_json")
                .build();
        //ассинхронная отправка сообщения с последующей обработкой в callback'e
        CompletableFuture<SendResult<String, User>> future = kafkaTemplate.send("javaguides-json", key, data);

        future.whenComplete((res, exception) -> {
            if(exception != null) {
                LOGGER.error("Failed to send message: {}",exception.getMessage());
            } else {
                LOGGER.info("Message send successfully: {}", res.getRecordMetadata());
            }
        });

        LOGGER.info(String.format("Message with key  %s sent -> %s", key, data.toString()));
    }
    public void syncSendMessage(User data) throws ExecutionException, InterruptedException {

        String key = UUID.randomUUID().toString();

        ProducerRecord<String, User> producerRecord = new ProducerRecord<>(
                "javaguides-json", key, data);
        producerRecord.headers().add("messageId", /*UUID.randomUUID().toString()*/"repeat".getBytes());

        //синхронная отправка сообщения
        SendResult<String, User> result = kafkaTemplate.send(producerRecord).get();

        LOGGER.info("Topic: {}", result.getRecordMetadata().topic());
        LOGGER.info("Partition: {}", result.getRecordMetadata().partition());
        LOGGER.info("Offcet: {}", result.getRecordMetadata().offset());

        LOGGER.info(String.format("Message with key  %s sent -> %s", key, data.toString()));
    }
}
