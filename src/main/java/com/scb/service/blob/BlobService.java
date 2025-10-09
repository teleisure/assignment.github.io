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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

@Service
public class BlobService {
    
    private static final Logger logger = LoggerFactory.getLogger(BlobService.class);
    private static final int BUFFER_SIZE = 8192; // 8KB buffer
    private static final long MAX_MEMORY_CHUNK = 10 * 1024 * 1024; // 10MB max in-memory chunk
    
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
     * Downloads a file from Azure Blob Storage using streaming to avoid OutOfMemoryError
     * for large files. This method processes the file in chunks rather than loading
     * the entire file into memory.
     */
    public Mono<Resource> downloadFileStreaming(String containerName, String fileName) {
        logger.info("BLOB|START DOWNLOAD FILE|CONTAINER: {}|FILE NAME: {}", containerName, fileName);
        
        return Mono.fromCallable(() -> {
            BlobContainerClient containerClient = getBlobServiceClient().getBlobContainerClient(containerName);
            BlobClient blobClient = containerClient.getBlobClient(fileName);
            
            // Get blob properties to determine size
            long blobSize = blobClient.getProperties().getBlobSize();
            logger.info("BLOB|BLOB SIZE: {} bytes", blobSize);
            
            // For very large files, use temporary file approach
            if (blobSize > MAX_MEMORY_CHUNK) {
                return downloadToTemporaryFile(blobClient, fileName);
            } else {
                return downloadToMemory(blobClient);
            }
        })
        .subscribeOn(Schedulers.boundedElastic())
        .doOnSuccess(resource -> logger.info("BLOB|DOWNLOAD COMPLETED|FILE: {}", fileName))
        .doOnError(error -> logger.error("BLOB|DOWNLOAD FAILED|FILE: {}|ERROR: {}", fileName, error.getMessage(), error));
    }
    
    /**
     * Downloads blob to memory for smaller files
     */
    private Resource downloadToMemory(BlobClient blobClient) {
        try {
            BlobDownloadResponse response = blobClient.downloadStream();
            byte[] data = response.getValue().readAllBytes();
            return new InputStreamResource(new ByteArrayInputStream(data));
        } catch (IOException e) {
            throw new RuntimeException("Failed to download blob to memory", e);
        }
    }
    
    /**
     * Downloads blob to a temporary file for large files to avoid memory issues
     */
    private Resource downloadToTemporaryFile(BlobClient blobClient, String fileName) {
        try {
            Path tempFile = Files.createTempFile("blob_download_", "_" + getFileNameFromPath(fileName));
            tempFile.toFile().deleteOnExit();
            
            logger.info("BLOB|DOWNLOADING TO TEMP FILE: {}", tempFile.toString());
            
            // Download in chunks to avoid memory issues
            try (InputStream inputStream = blobClient.openInputStream()) {
                Files.copy(inputStream, tempFile, StandardOpenOption.WRITE);
            }
            
            return new TemporaryFileResource(tempFile);
        } catch (IOException e) {
            throw new RuntimeException("Failed to download blob to temporary file", e);
        }
    }
    
    /**
     * Legacy method that causes OutOfMemoryError - kept for reference
     * @deprecated Use downloadFileStreaming instead
     */
    @Deprecated
    public Mono<Resource> downloadFile(String containerName, String fileName) {
        logger.info("BLOB|START DOWNLOAD FILE|CONTAINER: {}|FILE NAME: {}", containerName, fileName);
        
        return Mono.fromCallable(() -> {
            BlobContainerClient containerClient = getBlobServiceClient().getBlobContainerClient(containerName);
            BlobClient blobClient = containerClient.getBlobClient(fileName);
            
            // This approach loads the entire file into memory - causes OutOfMemoryError for large files
            BlobDownloadResponse response = blobClient.downloadStream();
            byte[] data = response.getValue().readAllBytes();
            
            logger.info("BLOB|BLOB URL: {}", blobClient.getBlobUrl());
            
            return new InputStreamResource(new ByteArrayInputStream(data));
        })
        .subscribeOn(Schedulers.boundedElastic())
        .doOnSuccess(resource -> logger.info("BLOB|DOWNLOAD COMPLETED|FILE: {}", fileName))
        .doOnError(error -> logger.error("BLOB|DOWNLOAD FAILED|FILE: {}|ERROR: {}", fileName, error.getMessage(), error));
    }
    
    private String getFileNameFromPath(String filePath) {
        return filePath.substring(filePath.lastIndexOf('/') + 1);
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
            return Files.newInputStream(tempFile);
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
            return "Temporary file resource for blob download: " + tempFile.toString();
        }
    }
}