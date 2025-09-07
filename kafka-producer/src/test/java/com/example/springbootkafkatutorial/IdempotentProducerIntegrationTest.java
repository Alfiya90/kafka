package com.example.springbootkafkatutorial;

import com.example.core.User;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.protocol.types.Field;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.Map;

@SpringBootTest
public class IdempotentProducerIntegrationTest {
    @Autowired
    KafkaTemplate<String, User> kafkaTemplate;
    @MockBean
    KafkaAdmin kafkaAdmin;
    @Test
    void testProducerConfig_whenIdempotenceEnabled_assertIdempotentProperties(){
        //Arrange
        ProducerFactory<String, User> producerFactory = kafkaTemplate.getProducerFactory();
        //Act
        Map<String, Object> config = producerFactory.getConfigurationProperties();
        //Assert
        Assertions.assertEquals("true", config.get(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG).toString());
        Assertions.assertEquals("all", config.get(ProducerConfig.ACKS_CONFIG).toString());
        if(config.containsKey(ProducerConfig.RETRIES_CONFIG)) {
            Assertions.assertTrue(
                    Integer.parseInt(config.get(ProducerConfig.RETRIES_CONFIG).toString()) > 0
            );
        }

    }
}
