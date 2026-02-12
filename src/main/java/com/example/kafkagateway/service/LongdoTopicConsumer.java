package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class LongdoTopicConsumer {

    private static final Logger log = LoggerFactory.getLogger(LongdoTopicConsumer.class);

    private final FlowReportService flowReportService;
    private final MessageSupport messageSupport;

    public LongdoTopicConsumer(FlowReportService flowReportService, MessageSupport messageSupport) {
        this.flowReportService = flowReportService;
        this.messageSupport = messageSupport;
    }

    @KafkaListener(
            id = "longdo-listener",
            clientIdPrefix = "longdo-listener",
            topics = "${app.topics.longdo}",
            groupId = "${app.groups.longdo}")
    public void consumeLongdo(ConsumerRecord<String, String> record) {
        GatewayMessage message = messageSupport.read(record.value());
        int partition = messageSupport.partitionFromMessage(message);
        flowReportService.recordLongdoConsumed(message, partition);

        log.info("Longdo consumed final message {} on partition {} with msgType={}",
                message.getMsgtext(), partition, message.getMsgType());
    }
}
