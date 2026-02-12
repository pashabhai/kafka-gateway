package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class MessageSupport {

    private final ObjectMapper objectMapper;
    private final int partitionCount;

    public MessageSupport(ObjectMapper objectMapper,
                          @Value("${app.partition-count}") int partitionCount) {
        this.objectMapper = objectMapper;
        this.partitionCount = partitionCount;
    }

    public GatewayMessage read(String json) {
        try {
            GatewayMessage message = objectMapper.readValue(json, GatewayMessage.class);
            validate(message);
            return message;
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid JSON payload", e);
        }
    }

    public int partitionFromMessage(GatewayMessage message) {
        int partitionId = Integer.parseInt(message.getPartitionId());
        return partitionId - 1;
    }

    private void validate(GatewayMessage message) {
        if (message.getPartitionId() == null || message.getMsgType() == null || message.getMsgtext() == null) {
            throw new IllegalArgumentException("Required fields: partitionId, msgType, msgtext");
        }

        int partitionId;
        try {
            partitionId = Integer.parseInt(message.getPartitionId());
        } catch (NumberFormatException ex) {
            throw new IllegalArgumentException("partitionId must be numeric", ex);
        }

        if (partitionId < 1 || partitionId > partitionCount) {
            throw new IllegalArgumentException("partitionId must be between 1 and " + partitionCount);
        }

        if (message.getHopCount() != null && message.getHopCount() < 0) {
            throw new IllegalArgumentException("hopCount must be >= 0");
        }
    }
}
