package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaMessageProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public KafkaMessageProducer(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public void send(String topic, GatewayMessage message, int partition) {
        try {
            String json = objectMapper.writeValueAsString(message);
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, partition, message.getPartitionId(), json);
            kafkaTemplate.send(record);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Unable to serialize message", e);
        }
    }
}
