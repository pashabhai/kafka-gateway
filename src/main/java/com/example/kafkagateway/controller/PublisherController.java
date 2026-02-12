package com.example.kafkagateway.controller;

import com.example.kafkagateway.service.SamplePublishService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/publisher")
public class PublisherController {

    private final SamplePublishService samplePublishService;
    private final int defaultCount;

    public PublisherController(SamplePublishService samplePublishService,
                               @Value("${app.publisher.count}") int defaultCount) {
        this.samplePublishService = samplePublishService;
        this.defaultCount = defaultCount;
    }

    @PostMapping("/sample")
    public ResponseEntity<Map<String, Object>> publishSample(
            @RequestParam(name = "count", required = false) Integer count) {
        int publishCount = count == null ? defaultCount : count;
        if (publishCount <= 0) {
            return ResponseEntity.badRequest()
                    .body(Map.of("error", "count must be greater than 0"));
        }

        SamplePublishService.PublishResult result = samplePublishService.publishRandom(publishCount);
        return ResponseEntity.ok(Map.of(
                "status", "published",
                "count", result.count(),
                "runId", result.runId(),
                "topic", "kafka-gateway"
        ));
    }
}
