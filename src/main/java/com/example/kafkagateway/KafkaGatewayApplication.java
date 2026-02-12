package com.example.kafkagateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class KafkaGatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaGatewayApplication.class, args);
    }
}
