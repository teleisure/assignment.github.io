package com.scb.service.merchant;

import com.scb.service.blob.BlobService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.io.Resource;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;

@Service
public class MerchantReportService {
    
    private static final Logger logger = LoggerFactory.getLogger(MerchantReportService.class);
    
    @Autowired
    private BlobService blobService;
    
    public Mono<ResponseEntity<Resource>> downloadMerchantReport(String reportType, String requestId, String requestedBy) {
        logger.info("MERCHANT REPORT DOWNLOAD|START");
        
        return findMerchantRequestReportDetail(reportType, requestId, requestedBy)
                .flatMap(reportDetail -> {
                    String containerName = "smc";
                    String fileName = reportDetail.getFileName();
                    
                    logger.info("MERCHANT REPORT DOWNLOAD|FIND MERCHANT REQUEST REPORT DETAIL|REPORT TYPE:{}|REQUEST ID:{}|REQUEST BY:{}", 
                               reportType, requestId, requestedBy);
                    
                    return blobService.downloadFileStreaming(containerName, fileName)
                            .map(ResponseEntity::ok);
                })
                .doOnSuccess(response -> logger.info("MERCHANT REPORT DOWNLOAD|SUCCESS"))
                .doOnError(error -> logger.error("MERCHANT REPORT DOWNLOAD|ERROR|{}", error.getMessage(), error));
    }
    
    private Mono<ReportDetail> findMerchantRequestReportDetail(String reportType, String requestId, String requestedBy) {
        // Mock implementation - replace with actual database query
        ReportDetail reportDetail = new ReportDetail();
        reportDetail.setFileName("outbound/report/6115ebf017fa47f493a5a90aec97b45b/DailyTransaction_20250513_20250813.csv");
        return Mono.just(reportDetail);
    }
    
    public static class ReportDetail {
        private String fileName;
        
        public String getFileName() {
            return fileName;
        }
        
        public void setFileName(String fileName) {
            this.fileName = fileName;
        }
    }
}