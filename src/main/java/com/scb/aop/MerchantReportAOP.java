package com.scb.aop;

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Aspect
@Component
public class MerchantReportAOP {
    
    private static final Logger logger = LoggerFactory.getLogger(MerchantReportAOP.class);
    
    @Around("execution(* com.scb.service.merchant.MerchantReportService.*(..))")
    public Object logMerchantReportMethods(ProceedingJoinPoint joinPoint) throws Throwable {
        String methodName = joinPoint.getSignature().getName();
        Object[] args = joinPoint.getArgs();
        
        logger.info("POST:/scb/merchant/merchant-report-api/merchant-report/report/{}/{}|START|{}", 
                   args.length > 0 ? args[0] : "UNKNOWN", 
                   args.length > 1 ? args[1] : "UNKNOWN", 
                   java.util.Arrays.toString(args));
        
        try {
            Object result = joinPoint.proceed();
            logger.info("POST:/scb/merchant/merchant-report-api/merchant-report/report/{}/{}|SUCCESS", 
                       args.length > 0 ? args[0] : "UNKNOWN", 
                       args.length > 1 ? args[1] : "UNKNOWN");
            return result;
        } catch (Exception e) {
            logger.error("POST:/scb/merchant/merchant-report-api/merchant-report/report/{}/{}|ERROR|{}", 
                        args.length > 0 ? args[0] : "UNKNOWN", 
                        args.length > 1 ? args[1] : "UNKNOWN", 
                        e.getMessage(), e);
            throw e;
        }
    }
}