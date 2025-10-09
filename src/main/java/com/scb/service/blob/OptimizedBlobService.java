package com.scb.service.blob;

import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobDownloadResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.InputStreamResource;
import org.springframework.core.io.Resource;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

@Service
public class OptimizedBlobService {
    
    private static final Logger logger = LoggerFactory.getLogger(OptimizedBlobService.class);
    
    // Memory-optimized buffer sizes
    private static final int SMALL_BUFFER_SIZE = 64 * 1024; // 64KB for small files
    private static final int LARGE_BUFFER_SIZE = 256 * 1024; // 256KB for large files
    private static final long MEMORY_THRESHOLD = 100 * 1024 * 1024; // 100MB threshold
    
    @Value("${azure.storage.connection-string:}")
    private String connectionString;
    
    private BlobServiceClient blobServiceClient;
    
    private BlobServiceClient getBlobServiceClient() {
        if (blobServiceClient == null) {
            blobServiceClient = new BlobServiceClientBuilder()
                    .connectionString(connectionString)
                    .buildClient();
        }
        return blobServiceClient;
    }
    
    /**
     * Memory-optimized download that handles large files without OOM
     */
    public Mono<Resource> downloadFileOptimized(String containerName, String fileName) {
        logger.info("OPTIMIZED BLOB|START DOWNLOAD|CONTAINER: {}|FILE: {}", containerName, fileName);
        
        return Mono.fromCallable(() -> {
            BlobContainerClient containerClient = getBlobServiceClient().getBlobContainerClient(containerName);
            BlobClient blobClient = containerClient.getBlobClient(fileName);
            
            // Get blob size first
            long blobSize = blobClient.getProperties().getBlobSize();
            logger.info("OPTIMIZED BLOB|BLOB SIZE: {} bytes ({} MB)", blobSize, blobSize / (1024 * 1024));
            
            // Choose strategy based on file size
            if (blobSize > MEMORY_THRESHOLD) {
                logger.info("OPTIMIZED BLOB|Using streaming approach for large file");
                return downloadWithStreaming(blobClient, fileName, blobSize);
            } else {
                logger.info("OPTIMIZED BLOB|Using memory approach for small file");
                return downloadWithMemoryOptimization(blobClient, blobSize);
            }
        })
        .subscribeOn(Schedulers.boundedElastic())
        .doOnSuccess(resource -> logger.info("OPTIMIZED BLOB|DOWNLOAD COMPLETED|FILE: {}", fileName))
        .doOnError(error -> logger.error("OPTIMIZED BLOB|DOWNLOAD FAILED|FILE: {}|ERROR: {}", fileName, error.getMessage(), error));
    }
    
    /**
     * Memory-optimized download for smaller files using pre-sized buffer
     */
    private Resource downloadWithMemoryOptimization(BlobClient blobClient, long blobSize) {
        try {
            BlobDownloadResponse response = blobClient.downloadStream();
            
            // Pre-allocate buffer with exact size + small overhead to avoid growth
            int bufferSize = (int) Math.min(blobSize + 1024, Integer.MAX_VALUE - 1);
            logger.info("OPTIMIZED BLOB|Pre-allocating buffer of {} bytes", bufferSize);
            
            try (ByteArrayOutputStream baos = new PreSizedByteArrayOutputStream(bufferSize);
                 InputStream inputStream = response.getValue()) {
                
                byte[] buffer = new byte[SMALL_BUFFER_SIZE];
                int bytesRead;
                
                while ((bytesRead = inputStream.read(buffer)) != -1) {
                    baos.write(buffer, 0, bytesRead);
                }
                
                return new InputStreamResource(new ByteArrayInputStream(baos.toByteArray()));
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to download blob with memory optimization", e);
        }
    }
    
    /**
     * Streaming download for large files using temporary file
     */
    private Resource downloadWithStreaming(BlobClient blobClient, String fileName, long blobSize) {
        try {
            Path tempFile = Files.createTempFile("blob_download_", "_" + getFileNameFromPath(fileName));
            tempFile.toFile().deleteOnExit();
            
            logger.info("OPTIMIZED BLOB|Streaming to temp file: {} ({} MB)", tempFile, blobSize / (1024 * 1024));
            
            BlobDownloadResponse response = blobClient.downloadStream();
            
            try (InputStream inputStream = response.getValue();
                 FileOutputStream fos = new FileOutputStream(tempFile.toFile());
                 BufferedOutputStream bos = new BufferedOutputStream(fos, LARGE_BUFFER_SIZE)) {
                
                byte[] buffer = new byte[LARGE_BUFFER_SIZE];
                int bytesRead;
                long totalBytes = 0;
                
                while ((bytesRead = inputStream.read(buffer)) != -1) {
                    bos.write(buffer, 0, bytesRead);
                    totalBytes += bytesRead;
                    
                    // Log progress for large files
                    if (totalBytes % (10 * 1024 * 1024) == 0) { // Every 10MB
                        logger.info("OPTIMIZED BLOB|Downloaded {} MB / {} MB", 
                                  totalBytes / (1024 * 1024), blobSize / (1024 * 1024));
                    }
                }
                
                bos.flush();
                logger.info("OPTIMIZED BLOB|Streaming completed: {} bytes", totalBytes);
            }
            
            return new TemporaryFileResource(tempFile);
        } catch (IOException e) {
            throw new RuntimeException("Failed to download blob with streaming", e);
        }
    }
    
    /**
     * Pre-sized ByteArrayOutputStream to avoid dynamic growth
     */
    private static class PreSizedByteArrayOutputStream extends ByteArrayOutputStream {
        public PreSizedByteArrayOutputStream(int size) {
            super(size);
        }
        
        @Override
        public synchronized void write(byte[] b, int off, int len) {
            // Check if we need to grow the buffer
            if (count + len > buf.length) {
                // Calculate new size more conservatively
                int newSize = Math.max(buf.length * 2, count + len);
                if (newSize < 0) { // Overflow check
                    newSize = Integer.MAX_VALUE;
                }
                byte[] newBuf = new byte[newSize];
                System.arraycopy(buf, 0, newBuf, 0, count);
                buf = newBuf;
            }
            super.write(b, off, len);
        }
    }
    
    /**
     * Custom Resource implementation for temporary files
     */
    private static class TemporaryFileResource implements Resource {
        private final Path tempFile;
        
        public TemporaryFileResource(Path tempFile) {
            this.tempFile = tempFile;
        }
        
        @Override
        public boolean exists() {
            return Files.exists(tempFile);
        }
        
        @Override
        public boolean isReadable() {
            return Files.isReadable(tempFile);
        }
        
        @Override
        public boolean isOpen() {
            return false;
        }
        
        @Override
        public boolean isFile() {
            return true;
        }
        
        @Override
        public java.net.URI getURI() throws IOException {
            return tempFile.toUri();
        }
        
        @Override
        public java.net.URL getURL() throws IOException {
            return tempFile.toUri().toURL();
        }
        
        @Override
        public InputStream getInputStream() throws IOException {
            return new BufferedInputStream(Files.newInputStream(tempFile), LARGE_BUFFER_SIZE);
        }
        
        @Override
        public long contentLength() throws IOException {
            return Files.size(tempFile);
        }
        
        @Override
        public long lastModified() throws IOException {
            return Files.getLastModifiedTime(tempFile).toMillis();
        }
        
        @Override
        public Resource createRelative(String relativePath) throws IOException {
            throw new UnsupportedOperationException("Cannot create relative resource from temporary file");
        }
        
        @Override
        public String getFilename() {
            return tempFile.getFileName().toString();
        }
        
        @Override
        public String getDescription() {
            return "Temporary file resource for optimized blob download: " + tempFile.toString();
        }
    }
    
    private String getFileNameFromPath(String filePath) {
        return filePath.substring(filePath.lastIndexOf('/') + 1);
    }
}