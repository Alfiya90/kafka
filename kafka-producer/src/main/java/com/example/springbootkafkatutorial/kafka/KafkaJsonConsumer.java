package com.example.springbootkafkatutorial.kafka;


import com.example.springbootkafkatutorial.exception.NonRetryableException;
import com.example.springbootkafkatutorial.exception.RetryableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;


/*@Component
@KafkaListener(topics = "javaguides-json", groupId = "myGroup")*/
public class KafkaJsonConsumer {
   /* @Autowired
    RestTemplate restTemplate;

    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaJsonConsumer.class);

    *//*KafkaHandler позвоkяет автоматически определять тип сообщения и мапить в нужный метод*//*
    @KafkaHandler
    public void jsonConsume(User user) {

            String url = "http://localhost:8090/500";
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
    }*/
}
