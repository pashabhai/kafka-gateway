package com.example.kafkagateway.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "app.publisher.enabled", havingValue = "true")
public class SampleMessagePublisher implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(SampleMessagePublisher.class);

    private final SamplePublishService samplePublishService;
    private final int count;

    public SampleMessagePublisher(SamplePublishService samplePublishService,
                                  @Value("${app.publisher.count}") int count) {
        this.samplePublishService = samplePublishService;
        this.count = count;
    }

    @Override
    public void run(ApplicationArguments args) {
        SamplePublishService.PublishResult result = samplePublishService.publishRandom(count);
        log.info("Published {} sample messages to topic kafka-gateway with runId={}",
                result.count(), result.runId());
    }
}
