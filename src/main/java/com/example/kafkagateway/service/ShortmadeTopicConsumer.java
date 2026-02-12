package com.example.kafkagateway.service;

import com.example.kafkagateway.model.GatewayMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ShortmadeTopicConsumer {

    private static final Logger log = LoggerFactory.getLogger(ShortmadeTopicConsumer.class);

    private final KafkaMessageProducer producer;
    private final FlowReportService flowReportService;
    private final MessageSupport messageSupport;
    private final String longdoTopic;

    public ShortmadeTopicConsumer(KafkaMessageProducer producer,
                                  FlowReportService flowReportService,
                                  MessageSupport messageSupport,
                                  @Value("${app.topics.longdo}") String longdoTopic) {
        this.producer = producer;
        this.flowReportService = flowReportService;
        this.messageSupport = messageSupport;
        this.longdoTopic = longdoTopic;
    }

    @KafkaListener(
            id = "shortmade-listener",
            clientIdPrefix = "shortmade-listener",
            topics = "${app.topics.shortmade}",
            groupId = "${app.groups.shortmade}")
    public void consumeShortmade(ConsumerRecord<String, String> record) {
        GatewayMessage message = messageSupport.read(record.value());
        int targetPartition = messageSupport.partitionFromMessage(message);
        int hopCount = message.getHopCount() == null ? 0 : message.getHopCount();

        if (hopCount != 1) {
            log.warn("Shortmade skipped msg {} due to invalid hopCount={}",
                    message.getMsgtext(), hopCount);
            return;
        }

        message.setMsgType("longdo");
        message.setHopCount(2);
        producer.send(longdoTopic, message, targetPartition);
        flowReportService.recordShortmadeToLongdo(message, targetPartition);

        log.info("Shortmade processed msg {} and forwarded to longdo partition {}",
                message.getMsgtext(), targetPartition);
    }
}
