package com.scb.controller;

import com.scb.service.merchant.MerchantReportService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/scb/merchant/merchant-report-api/merchant-report")
public class MerchantReportController {
    
    @Autowired
    private MerchantReportService merchantReportService;
    
    @PostMapping("/report/{reportType}/{requestId}")
    public Mono<ResponseEntity<org.springframework.core.io.Resource>> downloadReport(
            @PathVariable String reportType,
            @PathVariable String requestId,
            @RequestHeader("X-User-Email") String requestedBy) {
        
        return merchantReportService.downloadMerchantReport(reportType, requestId, requestedBy);
    }
}