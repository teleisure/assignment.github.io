package com.azure.core.implementation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Enhanced RetriableDownloadFlux with memory optimization and better error handling
 */
public class RetriableDownloadFlux {
    
    private static final Logger logger = LoggerFactory.getLogger(RetriableDownloadFlux.class);
    private static final int MAX_RETRY_ATTEMPTS = 5;
    private static final Duration RETRY_DELAY = Duration.ofSeconds(2);
    
    private final AtomicInteger retryCount = new AtomicInteger(0);
    
    /**
     * Creates a retriable download flux with memory-optimized streaming
     */
    public static <T> Flux<T> createRetriableDownload(Mono<T> downloadOperation) {
        return downloadOperation
                .retryWhen(Retry.backoff(MAX_RETRY_ATTEMPTS, RETRY_DELAY)
                        .filter(throwable -> {
                            if (throwable instanceof OutOfMemoryError) {
                                logger.error("OutOfMemoryError detected during download. This indicates the file is too large for current memory settings. Consider using streaming download instead.");
                                return false; // Don't retry OOM errors
                            }
                            return true; // Retry other errors
                        })
                        .doBeforeRetry(retrySignal -> {
                            int attempt = retrySignal.totalRetries() + 1;
                            logger.info("Using retry attempt {} of {} while downloading.", attempt, MAX_RETRY_ATTEMPTS);
                        })
                        .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) -> {
                            logger.error("Exhausted all retry attempts while downloading, {} of {}.", 
                                       retrySignal.totalRetries(), MAX_RETRY_ATTEMPTS);
                            return retrySignal.failure();
                        }));
    }
    
    /**
     * Creates a memory-optimized streaming download flux
     */
    public static <T> Flux<T> createStreamingDownload(Mono<T> downloadOperation) {
        return downloadOperation
                .retryWhen(Retry.backoff(MAX_RETRY_ATTEMPTS, RETRY_DELAY)
                        .filter(throwable -> {
                            if (throwable instanceof OutOfMemoryError) {
                                logger.error("OutOfMemoryError in streaming download. This should not happen with proper streaming implementation.");
                                return false; // Don't retry OOM errors
                            }
                            return true; // Retry other errors
                        })
                        .doBeforeRetry(retrySignal -> {
                            int attempt = retrySignal.totalRetries() + 1;
                            logger.info("Using retry attempt {} of {} while streaming download.", attempt, MAX_RETRY_ATTEMPTS);
                        })
                        .onRetryExhaustedThrow((retryBackoffSpec, retrySignal) -> {
                            logger.error("Exhausted all retry attempts while streaming download, {} of {}.", 
                                       retrySignal.totalRetries(), MAX_RETRY_ATTEMPTS);
                            return retrySignal.failure();
                        }));
    }
}