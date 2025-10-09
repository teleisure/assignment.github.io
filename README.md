# SCB Merchant Report Service - Memory Optimization

## Problem Analysis

The service was experiencing `OutOfMemoryError: Java heap space` when downloading large CSV files (1GB+) from Azure Blob Storage, despite having 3GB max heap configured.

### Root Cause
Even with `-Xmx3072m` (3GB max heap), downloading a 1GB file caused OOM because:

1. **Memory Multiplication**: The download process needs 2-3x the file size in memory
2. **Buffer Growth**: `ByteArrayOutputStream` doubles buffer size during growth, requiring peak memory of ~3GB
3. **Azure SDK Overhead**: Additional memory for internal processing and Reactor streams

## Solution

### 1. Memory-Optimized Download Strategy

**For files < 100MB**: Pre-allocated buffer approach
- Pre-allocate exact buffer size to avoid dynamic growth
- Use `PreSizedByteArrayOutputStream` to prevent buffer doubling

**For files ≥ 100MB**: Streaming approach
- Download directly to temporary file
- Process in 256KB chunks
- No in-memory accumulation

### 2. JVM Configuration Recommendations

```bash
# Current settings (causing OOM)
-Xms1024m -Xmx3072m -XX:+ExplicitGCInvokesConcurrent -XX:+HeapDumpOnOutOfMemoryError

# Recommended settings
-Xms2048m -Xmx4096m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:+ExplicitGCInvokesConcurrent -XX:+HeapDumpOnOutOfMemoryError -XX:+UseStringDeduplication
```

### 3. Key Optimizations

1. **Smart Buffer Management**
   - Pre-sized buffers for small files
   - Streaming for large files
   - 256KB chunk size for optimal performance

2. **Memory Monitoring**
   - Real-time heap usage monitoring
   - Automatic GC triggering at 75% usage
   - Detailed logging for troubleshooting

3. **Error Handling**
   - Retry logic with exponential backoff
   - Specific handling for OOM errors
   - Graceful degradation

## API Endpoints

### Optimized Endpoint (Recommended)
```
POST /scb/merchant/merchant-report-api/merchant-report/report/{reportType}/{requestId}/optimized
```

### Legacy Endpoint (May cause OOM)
```
POST /scb/merchant/merchant-report-api/merchant-report/report/{reportType}/{requestId}
```

## Configuration

### Environment Variables
```bash
AZURE_STORAGE_CONNECTION_STRING=your_connection_string
```

### Application Properties
```yaml
azure:
  storage:
    connection-string: ${AZURE_STORAGE_CONNECTION_STRING:}

logging:
  level:
    com.scb: INFO
    com.azure: INFO
```

## Memory Usage Comparison

| File Size | Legacy Approach | Optimized Approach |
|-----------|----------------|-------------------|
| 100MB     | ~200MB peak    | ~100MB peak       |
| 500MB     | ~1GB peak      | ~100MB peak       |
| 1GB       | ~3GB peak (OOM)| ~100MB peak       |
| 5GB       | OOM            | ~100MB peak       |

## Monitoring

The service includes built-in memory monitoring:
- Heap usage logged every 30 seconds
- Warnings at 80% usage
- Critical alerts at 90% usage
- Automatic GC at 75% usage

## Testing

To test with large files:
1. Set up Azure Blob Storage connection
2. Upload test files of various sizes
3. Use the optimized endpoint
4. Monitor memory usage in logs

## Migration Guide

1. Update JVM settings to recommended values
2. Deploy the optimized service
3. Update client applications to use `/optimized` endpoint
4. Monitor memory usage and performance
5. Gradually migrate all clients to optimized endpoint