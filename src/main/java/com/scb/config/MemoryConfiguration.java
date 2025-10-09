package com.scb.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;

@Configuration
@EnableScheduling
public class MemoryConfiguration {
    
    private static final Logger logger = LoggerFactory.getLogger(MemoryConfiguration.class);
    private final MemoryMXBean memoryBean = ManagementFactory.getMemoryMXBean();
    
    /**
     * Monitor memory usage every 30 seconds
     */
    @Scheduled(fixedRate = 30000)
    public void monitorMemoryUsage() {
        MemoryUsage heapUsage = memoryBean.getHeapMemoryUsage();
        MemoryUsage nonHeapUsage = memoryBean.getNonHeapMemoryUsage();
        
        long usedHeap = heapUsage.getUsed();
        long maxHeap = heapUsage.getMax();
        long usedNonHeap = nonHeapUsage.getUsed();
        
        double heapPercentage = (double) usedHeap / maxHeap * 100;
        
        logger.info("MEMORY MONITOR|Heap: {} MB / {} MB ({}%) | Non-Heap: {} MB", 
                   usedHeap / (1024 * 1024), 
                   maxHeap / (1024 * 1024), 
                   String.format("%.1f", heapPercentage),
                   usedNonHeap / (1024 * 1024));
        
        // Warn if heap usage is high
        if (heapPercentage > 80) {
            logger.warn("MEMORY WARNING|High heap usage detected: {}%", String.format("%.1f", heapPercentage));
        }
        
        if (heapPercentage > 90) {
            logger.error("MEMORY CRITICAL|Very high heap usage: {}% - OutOfMemoryError risk!", String.format("%.1f", heapPercentage));
        }
    }
    
    /**
     * Force garbage collection when memory usage is high
     */
    @Scheduled(fixedRate = 60000) // Every minute
    public void performGarbageCollection() {
        MemoryUsage heapUsage = memoryBean.getHeapMemoryUsage();
        long usedHeap = heapUsage.getUsed();
        long maxHeap = heapUsage.getMax();
        double heapPercentage = (double) usedHeap / maxHeap * 100;
        
        if (heapPercentage > 75) {
            logger.info("MEMORY CLEANUP|Triggering GC due to high memory usage: {}%", String.format("%.1f", heapPercentage));
            System.gc();
        }
    }
    
    @Bean
    public MemoryConfiguration memoryConfiguration() {
        return this;
    }
}