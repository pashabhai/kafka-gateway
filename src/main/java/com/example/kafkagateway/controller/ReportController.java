package com.example.kafkagateway.controller;

import com.example.kafkagateway.service.FlowReportService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/report")
public class ReportController {

    private final FlowReportService flowReportService;

    public ReportController(FlowReportService flowReportService) {
        this.flowReportService = flowReportService;
    }

    @GetMapping("/latest")
    public ResponseEntity<FlowReportService.ReportSnapshot> latest() {
        return ResponseEntity.ok(flowReportService.latestSnapshot());
    }
}
