package com.example.kafkaconsumer;

import com.example.core.User;
import com.example.kafkaconsumer.component.KafkaJsonConsumer;
import com.example.kafkaconsumer.entity.ProcessedEventEntity;
import com.example.kafkaconsumer.repository.ProcessedEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.Spy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.mock.mockito.SpyBean;
import org.springframework.http.*;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.web.client.RestTemplate;

import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@EmbeddedKafka(partitions = 1, controlledShutdown = true)
@SpringBootTest(properties = "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}")
public class UserCreatedEventHandlerIntegrationTest {

    @MockBean
    ProcessedEventRepository processedEventRepository;
    @MockBean
    RestTemplate restTemplate;
    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;
    @SpyBean
    KafkaJsonConsumer kafkaJsonConsumer;
    @Test
    public  void testUserCreatedHandler_HandlerEvent() throws ExecutionException, InterruptedException {
        User user = new User();
        user.setName("Альфия");
        user.setSurname("Исмагилова");

        String messageId = UUID.randomUUID().toString();
        String messageKey = UUID.randomUUID().toString();

        ProducerRecord<String, Object> record = new ProducerRecord<>(
                "javaguides-json",
                messageKey,
                user
        );

        record.headers().add("messageId", messageId.getBytes());
        record.headers().add(KafkaHeaders.RECEIVED_KEY, messageKey.getBytes());

        ProcessedEventEntity processedEventEntity = new ProcessedEventEntity();
        when(processedEventRepository.findByMessageId(anyString())).thenReturn(processedEventEntity);
        when(processedEventRepository.save(any(ProcessedEventEntity.class))).thenReturn(null);
        String responseBody = "{\"key\":\"value\"}";
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> response = new ResponseEntity(responseBody, headers, HttpStatus.OK);
        when(restTemplate.exchange(
                any(String.class),
                any(HttpMethod.class),
                isNull(),
                eq(String.class)
        )).thenReturn(response);

        kafkaTemplate.send(record).get();

        ArgumentCaptor<String> messageIdCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> messageKeyCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<User> userCaptor = ArgumentCaptor.forClass(User.class);

        verify(kafkaJsonConsumer, timeout(5000).times(1)).jsonConsume(userCaptor.capture(),
                messageIdCaptor.capture(),
                messageKeyCaptor.capture());

        Assertions.assertEquals(messageId, messageIdCaptor.getValue());
        Assertions.assertEquals(messageKey, messageKeyCaptor.getValue());


        ;

    }
}
