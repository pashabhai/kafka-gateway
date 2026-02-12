package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class GatewayTopicConsumer {

    private static final Logger log = LoggerFactory.getLogger(GatewayTopicConsumer.class);

    private final KafkaMessageProducer producer;
    private final FlowReportService flowReportService;
    private final MessageSupport messageSupport;
    private final String shortmadeTopic;
    private final String longdoTopic;

    public GatewayTopicConsumer(KafkaMessageProducer producer,
                                FlowReportService flowReportService,
                                MessageSupport messageSupport,
                                @Value("${app.topics.shortmade}") String shortmadeTopic,
                                @Value("${app.topics.longdo}") String longdoTopic) {
        this.producer = producer;
        this.flowReportService = flowReportService;
        this.messageSupport = messageSupport;
        this.shortmadeTopic = shortmadeTopic;
        this.longdoTopic = longdoTopic;
    }

    @KafkaListener(
            id = "gateway-listener",
            clientIdPrefix = "gateway-listener",
            topics = "${app.topics.gateway}",
            groupId = "${app.groups.gateway}")
    public void consumeGateway(ConsumerRecord<String, String> record) {
        GatewayMessage message = messageSupport.read(record.value());
        int targetPartition = messageSupport.partitionFromMessage(message);
        int hopCount = message.getHopCount() == null ? 0 : message.getHopCount();

        if ("shortmade".equalsIgnoreCase(message.getMsgType())) {
            if (hopCount != 0) {
                log.warn("Gateway skipped shortmade msg {} due to invalid hopCount={}",
                        message.getMsgtext(), hopCount);
                return;
            }
            message.setHopCount(1);
            producer.send(shortmadeTopic, message, targetPartition);
            flowReportService.recordGatewayToShortmade(message, targetPartition);
            log.info("Gateway routed msg {} to shortmade partition {}", message.getMsgtext(), targetPartition);
            return;
        }

        if ("longdo".equalsIgnoreCase(message.getMsgType())) {
            if (hopCount != 0) {
                log.warn("Gateway skipped longdo msg {} due to invalid hopCount={}",
                        message.getMsgtext(), hopCount);
                return;
            }
            message.setHopCount(2);
            producer.send(longdoTopic, message, targetPartition);
            flowReportService.recordGatewayToLongdo(message, targetPartition);
            log.info("Gateway routed msg {} to longdo partition {}", message.getMsgtext(), targetPartition);
            return;
        }

        log.warn("Gateway ignored message with unsupported msgType: {}", message.getMsgType());
    }
}
