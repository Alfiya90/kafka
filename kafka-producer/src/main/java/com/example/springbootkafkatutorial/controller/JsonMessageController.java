package com.example.springbootkafkatutorial.controller;

import com.example.core.User;
import com.example.springbootkafkatutorial.kafka.KafkaJsonProducer;

import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;

import java.util.concurrent.ExecutionException;

@Controller
@RequestMapping("/api/json")
public class JsonMessageController {
     KafkaJsonProducer kafkaJsonProducer;

    public JsonMessageController(KafkaJsonProducer kafkaJsonProducer) {
        this.kafkaJsonProducer = kafkaJsonProducer;
    }

    @PostMapping("/publish")
    public ResponseEntity<String>  publishJsonMessage(@RequestBody User user) throws ExecutionException, InterruptedException {
        kafkaJsonProducer.syncSendMessage(user);
        return ResponseEntity.ok(String.format("Sent json message -> %s", user.toString()));
    }
}
