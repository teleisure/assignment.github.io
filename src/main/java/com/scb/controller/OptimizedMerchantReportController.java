package com.scb.controller;

import com.scb.service.blob.OptimizedBlobService;
import com.scb.service.merchant.MerchantReportService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Mono;

@RestController
@RequestMapping("/scb/merchant/merchant-report-api/merchant-report")
public class OptimizedMerchantReportController {
    
    @Autowired
    private OptimizedBlobService optimizedBlobService;
    
    @Autowired
    private MerchantReportService merchantReportService;
    
    /**
     * Optimized endpoint for downloading large merchant reports
     * Uses streaming approach to avoid OutOfMemoryError
     */
    @PostMapping("/report/{reportType}/{requestId}/optimized")
    public Mono<ResponseEntity<org.springframework.core.io.Resource>> downloadReportOptimized(
            @PathVariable String reportType,
            @PathVariable String requestId,
            @RequestHeader("X-User-Email") String requestedBy) {
        
        return merchantReportService.findMerchantRequestReportDetail(reportType, requestId, requestedBy)
                .flatMap(reportDetail -> {
                    String containerName = "smc";
                    String fileName = reportDetail.getFileName();
                    
                    return optimizedBlobService.downloadFileOptimized(containerName, fileName)
                            .map(resource -> {
                                HttpHeaders headers = new HttpHeaders();
                                headers.setContentType(MediaType.APPLICATION_OCTET_STREAM);
                                headers.setContentDispositionFormData("attachment", 
                                    getFileNameFromPath(fileName));
                                headers.setCacheControl("no-cache, no-store, must-revalidate");
                                
                                return ResponseEntity.ok()
                                        .headers(headers)
                                        .body(resource);
                            });
                });
    }
    
    /**
     * Legacy endpoint (kept for backward compatibility)
     * May cause OutOfMemoryError with large files
     */
    @PostMapping("/report/{reportType}/{requestId}")
    public Mono<ResponseEntity<org.springframework.core.io.Resource>> downloadReport(
            @PathVariable String reportType,
            @PathVariable String requestId,
            @RequestHeader("X-User-Email") String requestedBy) {
        
        return merchantReportService.downloadMerchantReport(reportType, requestId, requestedBy);
    }
    
    private String getFileNameFromPath(String filePath) {
        return filePath.substring(filePath.lastIndexOf('/') + 1);
    }
}