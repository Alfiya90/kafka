package com.example.kafkaconsumer.component;

import com.example.core.User;
import com.example.kafkaconsumer.entity.ProcessedEventEntity;
import com.example.kafkaconsumer.exception.NonRetryableException;
import com.example.kafkaconsumer.exception.RetryableException;
import com.example.kafkaconsumer.repository.ProcessedEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;


    @Component
    @KafkaListener(topics = "javaguides-json", groupId = "myGroup")
    public class KafkaJsonConsumer {
        @Autowired
        RestTemplate restTemplate;
        @Autowired
        ProcessedEventRepository repository;

        private static final Logger LOGGER = LoggerFactory.getLogger(KafkaJsonConsumer.class);

        /*KafkaHandler позволяет автоматически определять тип сообщения и мапить в нужный метод*/
        @KafkaHandler
        @Transactional
        public void jsonConsume(@Payload User user,
                                @Header("messageId") String messageId,
                                @Header(KafkaHeaders.RECEIVED_KEY) String messageKey) {
            LOGGER.info(String.format("Resived response -> %s", user));
            ProcessedEventEntity processedEvent = repository.findByMessageId(messageId);

            if(processedEvent != null) {
                LOGGER.info(String.format("Dublicate massageId %s", messageId));
                return;
            }

            String url = "http://localhost:8090/200";
            try {
                ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.GET, null, String.class);
                if(HttpStatus.OK.value() == response.getStatusCode().value()) {
                    LOGGER.info(String.format("Resived response -> %s", response.getBody()));
                }
            } catch (ResourceAccessException e) {
                LOGGER.error(e.getMessage());
                throw new RetryableException(e);
            } catch (HttpServerErrorException e) {
                LOGGER.error(e.getMessage());
                throw  new NonRetryableException(e);
            }catch (Exception e) {
                LOGGER.error(e.getMessage());
                throw  new NonRetryableException(e);
            }

            try{
                repository.save( ProcessedEventEntity.builder()
                                .messageId(messageId)
                                .userId(user.getName())
                                .build());
            }catch (Exception e) {
                LOGGER.error(e.getMessage());
                throw  new NonRetryableException(e);
            }
        }
    }

