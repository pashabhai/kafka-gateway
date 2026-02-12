package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.ThreadLocalRandom;

@Service
public class SamplePublishService {

    private final KafkaMessageProducer producer;
    private final FlowReportService flowReportService;
    private final String gatewayTopic;

    public SamplePublishService(KafkaMessageProducer producer,
                                FlowReportService flowReportService,
                                @Value("${app.topics.gateway}") String gatewayTopic) {
        this.producer = producer;
        this.flowReportService = flowReportService;
        this.gatewayTopic = gatewayTopic;
    }

    public PublishResult publishRandom(int count) {
        String runId = flowReportService.startRun(count);
        for (int i = 0; i < count; i++) {
            int partitionId = ThreadLocalRandom.current().nextInt(1, 6);
            boolean shortmade = ThreadLocalRandom.current().nextBoolean();

            GatewayMessage message = new GatewayMessage();
            message.setPartitionId(String.valueOf(partitionId));
            message.setMsgType(shortmade ? "shortmade" : "longdo");
            message.setMsgtext(buildMsgText(shortmade));
            message.setHopCount(0);
            message.setRunId(runId);

            producer.send(gatewayTopic, message, partitionId - 1);
        }

        return new PublishResult(runId, count);
    }

    private String buildMsgText(boolean shortmade) {
        String prefix = shortmade ? "SM" : "LD";
        long suffix = ThreadLocalRandom.current().nextLong(100000000000000000L, 999999999999999999L);
        return prefix + suffix;
    }

    public record PublishResult(String runId, int count) {
    }
}
