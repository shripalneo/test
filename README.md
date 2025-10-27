# Box to SpringCM File Transfer - Technical Implementation Document

## Executive Summary

This document outlines the technical implementation approach for creating a file transfer service that moves documents from Box to SpringCM, honoring Box API rate limits and following existing Medley Route patterns.

## System Architecture Overview

```mermaid
graph TB
    subgraph "Client Layer"
        A[Web Client] --> B[REST API Endpoints]
    end
    
    subgraph "Medley Route Layer"
        B --> C[Single File Route]
        B --> D[Folder Transfer Route]
        B --> E[Task Status Route]
        B --> F[Rate Limit Status Route]
    end
    
    subgraph "Processing Layer"
        C --> G[Box Rate Limit Manager]
        D --> H[Task Manager]
        D --> I[Async Folder Processor]
        G --> J[Redis Rate Limit Store]
        H --> K[Redis Task Store]
    end
    
    subgraph "External APIs"
        G --> L[Box API]
        I --> L
        I --> M[SpringCM API]
        C --> L
        C --> M
    end
    
    subgraph "Background Jobs"
        N[Daily Limit Consumption Cron]
        O[Monthly Limit Consumption Cron]
        N --> G
        O --> G
    end
```

## Current Codebase Analysis

### Existing Integration Patterns

The Medley Route codebase follows consistent patterns for external API integrations:

1. **Route Structure**: All routes extend `MedleyRoute` class and implement:
   - `routeName()`: Unique route identifier
   - `routeInfo()`: Description of route functionality
   - `routePeriod()`: Scheduling configuration
   - `defineRouteDSL()`: Main route logic using Apache Camel DSL

2. **Authentication Management**: 
   - OAuth tokens are cached in Redis with expiration handling
   - Token refresh mechanisms are implemented for long-running processes
   - Examples: `AuthenticationHelper.java`, `UssoToken.java`

3. **Rate Limiting**: 
   - Implemented using Camel's `throttle()` component
   - Configuration-driven limits (e.g., `oracle.synnex.outbound.reqs.throttleCount`)
   - Time-based throttling (e.g., 10 calls per 5 minutes)

### Existing Box Integration

**Current Box Implementation:**
- **Configuration**: `BoxConfigUtil.java` handles Box API configuration with App User authentication
- **Authentication**: Uses Box App User authentication with private key and enterprise ID
- **File Handling**: `BoxFile.java` manages file metadata, streams, and upload status
- **Upload Pattern**: Uses Camel Box component (`box://files/upload`) with loop processing
- **File Processing**: `PrepareBoxProcessor.java` and `HandleBoxProcessor.java` for upload workflow
- **Error Handling**: `FileRetryPredicate.java` for retry logic and `RedeliveryProcessor.java` for failed uploads

**Key Components:**
```java
// Box Configuration (existing pattern)
BoxConfiguration boxConfig = BoxConfigUtil.getBoxConfig(context);
boxConfig.setClientId("{{box.clientId}}");
boxConfig.setClientSecret("{{box.clientSecret}}");
boxConfig.setUserId("{{box.clientUserId}}");
boxConfig.setEnterpriseId("{{box.enterpriseId}}");
boxConfig.setAuthenticationType(BoxConfiguration.APP_USER_AUTHENTICATION);
boxConfig.setPrivateKeyPassword("{{box.privateKeyPassword}}");
boxConfig.setPrivateKeyFile(path.toString());

// Box File Processing (existing pattern)
public class BoxFile {
    private byte[] file;
    private ByteArrayInputStream fileStream;
    private String fileName;
    private String boxFolderId;
    private String objectId;
    private boolean uploaded;
    private int rerun;
}
```

**Existing Upload Pattern:**
```java
// Loop through files and upload to Box
.loop(header("loopSize"))
    .copy()
    .process(new PrepareBoxProcessor()) // Sets Box headers
    .to("box://files/upload")
    .process(new HandleBoxProcessor()) // Handles upload result
.end()
```

### Existing SpringCM Integration

**Current SpringCM Implementation:**
- **Endpoints**: Uses different endpoints for production vs staging
  - Production: `https://apina21.springcm.com/v201411`
  - Staging: `https://apiuatna11.springcm.com/v201411`
- **Authentication**: OAuth token-based authentication with automatic refresh
- **File Upload**: Multipart form data uploads using Apache HTTP Client
- **Document Management**: Creates documents and manages workflows
- **Download Pattern**: Uses `https://apidownload{instance}.springcm.com/` for file downloads
- **Upload Pattern**: Uses `https://apiupload{instance}.springcm.com/v2/` for file uploads

**Key Patterns:**
```java
// SpringCM Download Pattern (existing)
.toD("restapi://api1?" +
    "method=get" +
    "&headers=Authorization=Bearer ${property.springcmAccessToken}" +
    "&url=https://apidownload" + instance + ".springcm.com/" + apiId + "/documents/" + docId)

// SpringCM Upload Pattern (existing)
.toD("restapi://api2?" +
    "method=post" +
    "&headers=Authorization=Bearer ${property.springcmAccessToken}" +
    "&url=https://apiupload" + instance + ".springcm.com/v2/" + accountId + "/folders/" + folderId + "/documents" +
    "&queryParams=name=" + fileName)
```

### Async Task Management for Folder Operations

**Task ID System:**
The codebase already has robust task management patterns using `MnaTaskHelper.java` and task ID generation. For folder operations that may contain many files, we'll implement an async task system:

**Task Creation Pattern:**
```java
public class BoxToSpringCMTaskManager {
    
    public String createTransferTask(String sourcePath, String targetFolderId, String transferType) {
        // Generate unique task ID
        String taskId = "box-springcm-" + UUID.randomUUID().toString();
        
        // Store task metadata in Redis
        TransferTask task = new TransferTask();
        task.setTaskId(taskId);
        task.setSourcePath(sourcePath);
        task.setTargetFolderId(targetFolderId);
        task.setTransferType(transferType); // "file" or "folder"
        task.setStatus("PENDING");
        task.setCreatedAt(Instant.now());
        
        redisTemplate.opsForValue().set("transfer:task:" + taskId, task, Duration.ofDays(7));
        
        return taskId;
    }
    
    public TransferTask getTaskStatus(String taskId) {
        return (TransferTask) redisTemplate.opsForValue().get("transfer:task:" + taskId);
    }
    
    public void updateTaskStatus(String taskId, String status, String message) {
        TransferTask task = getTaskStatus(taskId);
        if (task != null) {
            task.setStatus(status);
            task.setLastUpdated(Instant.now());
            task.setMessage(message);
            redisTemplate.opsForValue().set("transfer:task:" + taskId, task, Duration.ofDays(7));
        }
    }
}
```

**Transfer Task Model:**
```java
public class TransferTask {
    private String taskId;
    private String sourcePath;
    private String targetFolderId;
    private String transferType; // "file" or "folder"
    private String status; // "PENDING", "IN_PROGRESS", "COMPLETED", "FAILED"
    private Instant createdAt;
    private Instant lastUpdated;
    private String message;
    private int totalFiles;
    private int processedFiles;
    private int failedFiles;
    private List<String> errorMessages;
    
    // Getters and setters
}
```

## Proposed Implementation

### 1. Route Architecture

**Route Name**: `box-to-springcm-transfer`

**Core Components:**
1. **BoxFileDownloader**: Downloads files from Box API
2. **SpringCMUploader**: Uploads files to SpringCM
3. **RateLimitManager**: Manages Box API rate limiting
4. **TransferOrchestrator**: Coordinates the transfer process

### 2. Authentication Strategy

**Box Authentication:**
- Use existing `BoxConfigUtil` for configuration
- Implement token refresh mechanism for long-running transfers
- Cache access tokens in Redis with appropriate expiration

**SpringCM Authentication:**
- Implement OAuth token management similar to existing patterns
- Use client credentials flow for service-to-service authentication
- Cache tokens with refresh logic

### 3. Rate Limiting Implementation

**Box API Rate Limits:**
- **Free Tier**: 10 requests per minute, 10,000 requests per month
- **Enterprise**: 1000 requests per minute, 1,000,000 requests per month
- **Implementation**: Use Camel throttle component with configurable limits

```java
.throttle(simple("${property.boxRemainingPerMinute}")).timePeriodMillis(60000) // Dynamic calls per minute
```

**Rate Limit Tracking System:**

**Redis-based Limit Storage:**
```java
// Rate limit keys structure
box.rateLimit.minute.{timestamp} = remaining_requests
box.rateLimit.month.{year-month} = remaining_requests
box.rateLimit.daily.{date} = remaining_requests
box.rateLimit.lastReset = timestamp
```

**Rate Limit Manager Component:**
```java
public class BoxRateLimitManager {
    private static final String MINUTE_LIMIT_KEY = "box.rateLimit.minute.%d";
    private static final String MONTHLY_LIMIT_KEY = "box.rateLimit.month.%s";
    private static final String DAILY_LIMIT_KEY = "box.rateLimit.daily.%s";
    
    public boolean canMakeRequest() {
        // Check minute, daily, and monthly limits
        return getRemainingMinute() > 0 && 
               getRemainingDaily() > 0 && 
               getRemainingMonthly() > 0;
    }
    
    public void consumeRequest() {
        // Decrement all relevant counters
        decrementMinuteLimit();
        decrementDailyLimit();
        decrementMonthlyLimit();
    }
    
    public int getRemainingMinute() {
        String key = String.format(MINUTE_LIMIT_KEY, getCurrentMinute());
        return redis.get(key, Integer.class);
    }
}
```

**Retry Strategy:**
- Implement exponential backoff for rate limit exceeded (HTTP 429)
- Queue failed requests for retry with priority based on file age
- Log rate limit violations for monitoring
- Automatic limit reset detection and handling

### 4. Cron-based Limit Consumption System

**End-of-Day Cron Job:**
```java
public class BoxLimitConsumptionCron extends MedleyRoute {
    
    @Override
    public String routeName() {
        return "box-limit-consumption-cron";
    }
    
    @Override
    public String routeInfo() {
        return "Consumes remaining Box API limits at end of day";
    }
    
    @Override
    public String routePeriod() {
        return "0 0 23 * * ?"; // Run at 11 PM daily
    }
    
    @Override
    public void defineRouteDSL() throws Exception {
        from("timer://limitConsumption?period=86400000") // Daily
            .bean(BoxLimitConsumptionProcessor.class, "consumeRemainingLimits")
            .log("Box limit consumption completed for ${date:now:yyyy-MM-dd}")
            .end();
    }
}
```

**Limit Consumption Processor:**
```java
public class BoxLimitConsumptionProcessor {
    
    public void consumeRemainingLimits(Exchange exchange) {
        BoxRateLimitManager rateLimitManager = new BoxRateLimitManager();
        
        // Get remaining limits
        int remainingDaily = rateLimitManager.getRemainingDaily();
        int remainingMonthly = rateLimitManager.getRemainingMonthly();
        
        logger.info("Consuming remaining limits - Daily: {}, Monthly: {}", 
                   remainingDaily, remainingMonthly);
        
        if (remainingDaily > 0) {
            // Strategy 1: Pre-fetch files for next day
            prefetchFilesForNextDay(remainingDaily);
            
            // Strategy 2: Update file metadata
            updateFileMetadata(remainingDaily);
            
            // Strategy 3: Clean up old temporary files
            cleanupTempFiles(remainingDaily);
        }
        
        // Reset daily counter for next day
        rateLimitManager.resetDailyLimit();
    }
    
    private void prefetchFilesForNextDay(int remainingRequests) {
        // Get list of files to process tomorrow
        List<String> tomorrowFiles = getFilesForTomorrow();
        
        for (int i = 0; i < Math.min(remainingRequests, tomorrowFiles.size()); i++) {
            String fileId = tomorrowFiles.get(i);
            // Pre-fetch file metadata
            fetchFileMetadata(fileId);
        }
    }
    
    private void updateFileMetadata(int remainingRequests) {
        // Update metadata for files that might have changed
        List<String> staleFiles = getStaleMetadataFiles();
        
        for (int i = 0; i < Math.min(remainingRequests, staleFiles.size()); i++) {
            String fileId = staleFiles.get(i);
            updateFileInfo(fileId);
        }
    }
}
```

**Monthly Limit Consumption:**
```java
public class BoxMonthlyLimitConsumptionCron extends MedleyRoute {
    
    @Override
    public String routeName() {
        return "box-monthly-limit-consumption";
    }
    
    @Override
    public String routePeriod() {
        return "0 0 0 1 * ?"; // Run on 1st of every month
    }
    
    @Override
    public void defineRouteDSL() throws Exception {
        from("timer://monthlyLimitConsumption?period=2592000000") // Monthly
            .bean(BoxMonthlyLimitProcessor.class, "consumeMonthlyLimits")
            .log("Monthly Box limit consumption completed for ${date:now:yyyy-MM}")
            .end();
    }
}
```

**Smart Limit Consumption Strategies:**

1. **File Pre-processing:**
   - Pre-fetch file metadata for upcoming transfers
   - Validate file permissions and accessibility
   - Update file modification timestamps

2. **Batch Operations:**
   - Group files by folder for efficient processing
   - Pre-calculate file checksums for integrity verification
   - Update transfer queue priorities

3. **Maintenance Tasks:**
   - Clean up old temporary files
   - Update file indexing and search metadata
   - Perform health checks on Box API connectivity

4. **Analytics and Reporting:**
   - Generate transfer statistics and reports
   - Update usage analytics dashboards
   - Prepare monthly transfer summaries

**Configuration for Limit Consumption:**
```properties
# Limit consumption settings
box.limitConsumption.enabled=true
box.limitConsumption.dailyThreshold=100
box.limitConsumption.monthlyThreshold=1000
box.limitConsumption.prefetchEnabled=true
box.limitConsumption.maintenanceEnabled=true

# Cron schedules
box.limitConsumption.dailyCron=0 0 23 * * ?
box.limitConsumption.monthlyCron=0 0 0 1 * ?
```

### 5. File Transfer Process

## Single File Transfer Flow

```mermaid
sequenceDiagram
    participant Client
    participant API as "REST API"
    participant Validator as "Request Validator"
    participant RateLimit as "Rate Limit Manager"
    participant BoxAPI as "Box API"
    participant SpringCM as "SpringCM API"
    participant Redis as "Redis Store"
    
    Client->>API: POST /transfer/file
    Note over Client,API: {fileId, fileName, targetFolderId}
    
    API->>Validator: Validate Request
    Validator-->>API: Validation Result
    
    API->>RateLimit: Check Rate Limits
    RateLimit->>Redis: Get Current Limits
    Redis-->>RateLimit: Remaining Counts
    RateLimit-->>API: Can Make Request?
    
    alt Rate Limit OK
        API->>BoxAPI: GET /files/{fileId}/content
        BoxAPI-->>API: File Data
        
        API->>SpringCM: POST /folders/{folderId}/documents
        SpringCM-->>API: Document Created
        
        API->>RateLimit: Consume Request
        RateLimit->>Redis: Decrement Counters
        
        API-->>Client: Success Response
        Note over Client,API: {status: "success", springcmDocumentId}
        
    else Rate Limit Exceeded
        API-->>Client: 429 Rate Limit Exceeded
        Note over Client,API: {error: "Rate limit exceeded", retryAfter}
    end
```

## Rate Limit Management Flow

```mermaid
graph TD
    A[API Request] --> B{Rate Limit Check}
    B -->|OK| C[Process Request]
    B -->|Exceeded| D[Return 429 Error]
    
    C --> E[Consume Rate Limit]
    E --> F[Update Redis Counters]
    F --> G[Return Success]
    
    H[Daily Cron Job] --> I[Check Remaining Limits]
    I --> J{Remaining > Threshold?}
    J -->|Yes| K[Pre-fetch Files]
    J -->|Yes| L[Update Metadata]
    J -->|Yes| M[Cleanup Tasks]
    J -->|No| N[Skip Consumption]
    
    K --> O[Reset Daily Counter]
    L --> O
    M --> O
    N --> O
    
    P[Monthly Cron Job] --> Q[Check Monthly Limits]
    Q --> R{Remaining > Threshold?}
    R -->|Yes| S[Batch Operations]
    R -->|Yes| T[Analytics Generation]
    R -->|No| U[Skip Consumption]
    
    S --> V[Reset Monthly Counter]
    T --> V
    U --> V
```

**Single File Transfer (Synchronous):**
```java
public class SingleFileTransferRoute extends MedleyRoute {
    
    @Override
    public void defineRouteDSL() throws Exception {
        from("ustart://transferSingleFile")
            // Step 1: Validate input
            .bean(BoxToSpringCMValidator.class, "validateSingleFileRequest")
            
            // Step 2: Check rate limits
            .bean(BoxRateLimitManager.class, "checkAndConsumeRequest")
            .choice().when(simple("${property.canMakeRequest} == false"))
                .throwException(new RateLimitExceededException("Box API rate limit exceeded"))
            .end()
            
            // Step 3: Download from Box
            .toD("restapi://boxDownload?" +
                "method=get" +
                "&headers=Authorization=Bearer ${property.boxAccessToken}" +
                "&url=https://api.box.com/2.0/files/${property.fileId}/content")
            
            // Step 4: Upload to SpringCM
            .toD("restapi://springcmUpload?" +
                "method=post" +
                "&headers=Authorization=Bearer ${property.springcmAccessToken}" +
                "&url=https://apiuploaduatna11.springcm.com/v2/${property.targetFolderId}/documents" +
                "&queryParams=name=${property.fileName}")
            
            // Step 5: Return success response
            .setBody(simple("{\"status\":\"success\",\"message\":\"File transferred successfully\"}"))
            .end();
    }
}
```

## Folder Transfer Flow (Asynchronous)

```mermaid
sequenceDiagram
    participant Client
    participant API as "REST API"
    participant TaskMgr as "Task Manager"
    participant Redis as "Redis Store"
    participant AsyncProc as "Async Processor"
    participant BoxAPI as "Box API"
    participant SpringCM as "SpringCM API"
    
    Client->>API: POST /transfer/folder
    Note over Client,API: {folderId, targetFolderId, recursive}
    
    API->>TaskMgr: Create Transfer Task
    TaskMgr->>Redis: Store Task Metadata
    Redis-->>TaskMgr: Task Stored
    TaskMgr-->>API: Task ID Generated
    
    API-->>Client: 202 Accepted
    Note over Client,API: {taskId, status: "PENDING"}
    
    API->>AsyncProc: Start Background Processing
    
    loop For Each File in Folder
        AsyncProc->>BoxAPI: GET /folders/{folderId}/items
        BoxAPI-->>AsyncProc: File List
        
        AsyncProc->>TaskMgr: Update Progress
        TaskMgr->>Redis: Update Task Status
        
        alt Rate Limit OK
            AsyncProc->>BoxAPI: GET /files/{fileId}/content
            BoxAPI-->>AsyncProc: File Data
            
            AsyncProc->>SpringCM: POST /folders/{folderId}/documents
            SpringCM-->>AsyncProc: Document Created
            
            AsyncProc->>TaskMgr: Increment Processed Count
            
        else Rate Limit Exceeded
            AsyncProc->>TaskMgr: Queue for Retry
            TaskMgr->>Redis: Store Retry Queue
        end
    end
    
    AsyncProc->>TaskMgr: Mark Task Complete
    TaskMgr->>Redis: Update Final Status
    
    Note over Client: Client can poll GET /task/{taskId} for status
```
```java
public class FolderTransferRoute extends MedleyRoute {
    
    @Override
    public void defineRouteDSL() throws Exception {
        from("ustart://transferFolder")
            // Step 1: Validate input and create task
            .bean(BoxToSpringCMValidator.class, "validateFolderRequest")
            .bean(BoxToSpringCMTaskManager.class, "createTransferTask")
            .setBody(simple("{\"taskId\":\"${property.taskId}\",\"status\":\"PENDING\"}"))
            
            // Step 2: Start async processing (fire and forget)
            .to("direct:asyncFolderTransfer")
            .end();
            
        // Async folder processing route
        from("direct:asyncFolderTransfer")
            .process(exchange -> {
                String taskId = exchange.getProperty("taskId", String.class);
                String folderId = exchange.getProperty("sourceFolderId", String.class);
                
                // Update task status
                taskManager.updateTaskStatus(taskId, "IN_PROGRESS", "Starting folder transfer");
                
                // Start background processing
                CompletableFuture.runAsync(() -> {
                    processFolderTransfer(taskId, folderId);
                });
            })
            .end();
    }
    
    private void processFolderTransfer(String taskId, String folderId) {
        try {
            // Step 1: Get folder contents from Box
            List<BoxFileInfo> files = getBoxFolderContents(folderId);
            taskManager.updateTaskProgress(taskId, files.size(), 0, 0);
            
            // Step 2: Process each file
            for (BoxFileInfo fileInfo : files) {
                try {
                    // Check rate limits before each file
                    if (!rateLimitManager.canMakeRequest()) {
                        // Queue for retry later
                        queueFileForRetry(taskId, fileInfo);
                        continue;
                    }
                    
                    // Download file from Box
                    byte[] fileData = downloadBoxFile(fileInfo.getId());
                    
                    // Upload to SpringCM
                    uploadToSpringCM(fileData, fileInfo.getName());
                    
                    // Update progress
                    taskManager.incrementProcessedFiles(taskId);
                    
                } catch (Exception e) {
                    taskManager.incrementFailedFiles(taskId, e.getMessage());
                }
            }
            
            // Mark task as completed
            taskManager.updateTaskStatus(taskId, "COMPLETED", "Folder transfer completed");
            
        } catch (Exception e) {
            taskManager.updateTaskStatus(taskId, "FAILED", e.getMessage());
        }
    }
}
```

**Box Folder Discovery (Enhanced):**
```java
public class BoxFolderDiscoveryProcessor {
    
    public List<BoxFileInfo> getBoxFolderContents(String folderId) {
        List<BoxFileInfo> allFiles = new ArrayList<>();
        String offset = "0";
        
        do {
            // Get folder contents with pagination
            String response = restApiClient.get(
                "https://api.box.com/2.0/folders/" + folderId + "/items",
                Map.of("Authorization", "Bearer " + accessToken),
                Map.of("offset", offset, "limit", "1000", "fields", "id,name,size,modified_at,type")
            );
            
            BoxFolderResponse folderResponse = objectMapper.readValue(response, BoxFolderResponse.class);
            
            for (BoxItem item : folderResponse.getEntries()) {
                if ("file".equals(item.getType())) {
                    allFiles.add(new BoxFileInfo(item.getId(), item.getName(), item.getSize()));
                } else if ("folder".equals(item.getType())) {
                    // Recursively get subfolder contents
                    allFiles.addAll(getBoxFolderContents(item.getId()));
                }
            }
            
            offset = folderResponse.getNextOffset();
            
        } while (offset != null);
        
        return allFiles;
    }
}
```

### 6. API Endpoints and Response Formats

**Single File Transfer Endpoint:**
```http
POST /api/box-to-springcm/transfer/file
Content-Type: application/json

{
    "fileId": "2025719646493",
    "fileName": "document.pdf",
    "targetFolderId": "dedfb0e8-beb0-f011-a149-9440c98d8e91"
}

Response (200 OK):
{
    "status": "success",
    "message": "File transferred successfully",
    "fileId": "2025719646493",
    "fileName": "document.pdf",
    "springcmDocumentId": "new-document-id"
}
```

**Folder Transfer Endpoint:**
```http
POST /api/box-to-springcm/transfer/folder
Content-Type: application/json

{
    "folderId": "0",
    "targetFolderId": "dedfb0e8-beb0-f011-a149-9440c98d8e91",
    "recursive": true
}

Response (202 Accepted):
{
    "taskId": "box-springcm-123e4567-e89b-12d3-a456-426614174000",
    "status": "PENDING",
    "message": "Folder transfer initiated"
}
```

**Task Status Endpoint:**
```http
GET /api/box-to-springcm/task/{taskId}

Response (200 OK):
{
    "taskId": "box-springcm-123e4567-e89b-12d3-a456-426614174000",
    "status": "IN_PROGRESS",
    "sourcePath": "0",
    "targetFolderId": "dedfb0e8-beb0-f011-a149-9440c98d8e91",
    "transferType": "folder",
    "totalFiles": 150,
    "processedFiles": 45,
    "failedFiles": 2,
    "progress": 30.0,
    "createdAt": "2024-01-15T10:30:00Z",
    "lastUpdated": "2024-01-15T10:35:00Z",
    "message": "Processing files...",
    "errorMessages": [
        "Failed to upload file1.pdf: Rate limit exceeded",
        "Failed to upload file2.docx: Invalid file format"
    ]
}
```

**Rate Limit Status Endpoint:**
```http
GET /api/box-to-springcm/rate-limit/status

Response (200 OK):
{
    "remainingMinute": 8,
    "remainingDaily": 9950,
    "remainingMonthly": 99950,
    "canMakeRequest": true,
    "nextResetTime": "2024-01-15T10:36:00Z",
    "statusMessage": "Rate limit OK"
}
```

### 7. Error Handling and Monitoring

**Error Handling:**
- Implement retry logic for transient failures
- Log all transfer attempts with structured logging
- Handle file size limits and format restrictions
- Implement dead letter queue for failed transfers

**Monitoring:**
- Track transfer success/failure rates
- Monitor API rate limit usage
- Log transfer metrics (file count, size, duration)
- Alert on consecutive failures

### 6. Redis Data Structure for Rate Limit Tracking

## Redis Data Structure Visualization

```mermaid
graph TB
    subgraph "Rate Limit Keys"
        A[box:rateLimit:minute:1640995200] --> A1[remaining_requests: 8]
        B[box:rateLimit:daily:2024-01-15] --> B1[remaining_requests: 9950]
        C[box:rateLimit:monthly:2024-01] --> C1[remaining_requests: 99950]
    end
    
    subgraph "Configuration Keys"
        D[box:rateLimit:config:minuteLimit] --> D1[10]
        E[box:rateLimit:config:dailyLimit] --> E1[10000]
        F[box:rateLimit:config:monthlyLimit] --> F1[100000]
    end
    
    subgraph "Usage Analytics Keys"
        G[box:rateLimit:usage:daily:2024-01-15] --> G1[total_requests: 50]
        H[box:rateLimit:usage:monthly:2024-01] --> H1[total_requests: 50]
        I[box:rateLimit:usage:peak:minute] --> I1[highest_per_minute: 8]
    end
    
    subgraph "Task Management Keys"
        J[transfer:task:box-springcm-uuid] --> J1[task_metadata]
        K[transfer:retry:queue] --> K1[failed_files_list]
    end
    
    subgraph "TTL Management"
        L[box:rateLimit:minute:expiry:1640995200] --> L1[TTL: 60 seconds]
        M[box:rateLimit:daily:expiry:2024-01-15] --> M1[TTL: 24 hours]
        N[box:rateLimit:monthly:expiry:2024-01] --> N1[TTL: 31 days]
    end
```

**Rate Limit Storage Schema:**
```redis
# Minute-level tracking (sliding window)
box:rateLimit:minute:{timestamp} = remaining_requests
box:rateLimit:minute:expiry:{timestamp} = TTL_in_seconds

# Daily tracking
box:rateLimit:daily:{YYYY-MM-DD} = remaining_requests
box:rateLimit:daily:expiry:{YYYY-MM-DD} = TTL_in_seconds

# Monthly tracking  
box:rateLimit:monthly:{YYYY-MM} = remaining_requests
box:rateLimit:monthly:expiry:{YYYY-MM} = TTL_in_seconds

# Configuration and state
box:rateLimit:config:minuteLimit = 10
box:rateLimit:config:dailyLimit = 10000
box:rateLimit:config:monthlyLimit = 100000
box:rateLimit:lastReset:daily = timestamp
box:rateLimit:lastReset:monthly = timestamp

# Usage analytics
box:rateLimit:usage:daily:{YYYY-MM-DD} = total_requests_made
box:rateLimit:usage:monthly:{YYYY-MM} = total_requests_made
box:rateLimit:usage:peak:minute = highest_requests_per_minute
```

**Rate Limit Manager Implementation:**
```java
@Component
public class BoxRateLimitManager {
    
    @Autowired
    private RedisTemplate<String, Object> redisTemplate;
    
    private static final String MINUTE_KEY = "box:rateLimit:minute:%d";
    private static final String DAILY_KEY = "box:rateLimit:daily:%s";
    private static final String MONTHLY_KEY = "box:rateLimit:monthly:%s";
    private static final String USAGE_KEY = "box:rateLimit:usage:%s:%s";
    
    public RateLimitStatus checkRateLimit() {
        long currentMinute = getCurrentMinute();
        String today = getCurrentDate();
        String currentMonth = getCurrentMonth();
        
        int remainingMinute = getRemainingRequests(MINUTE_KEY, currentMinute, 10);
        int remainingDaily = getRemainingRequests(DAILY_KEY, today, 10000);
        int remainingMonthly = getRemainingRequests(MONTHLY_KEY, currentMonth, 100000);
        
        return new RateLimitStatus(remainingMinute, remainingDaily, remainingMonthly);
    }
    
    public boolean consumeRequest() {
        RateLimitStatus status = checkRateLimit();
        
        if (status.canMakeRequest()) {
            decrementCounter(MINUTE_KEY, getCurrentMinute());
            decrementCounter(DAILY_KEY, getCurrentDate());
            decrementCounter(MONTHLY_KEY, getCurrentMonth());
            
            // Track usage
            incrementUsage("daily", getCurrentDate());
            incrementUsage("monthly", getCurrentMonth());
            
            return true;
        }
        return false;
    }
    
    public void resetDailyLimits() {
        String today = getCurrentDate();
        redisTemplate.opsForValue().set(
            String.format(DAILY_KEY, today), 
            10000, 
            Duration.ofDays(1)
        );
    }
    
    public void resetMonthlyLimits() {
        String currentMonth = getCurrentMonth();
        redisTemplate.opsForValue().set(
            String.format(MONTHLY_KEY, currentMonth), 
            100000, 
            Duration.ofDays(31)
        );
    }
    
    public RateLimitAnalytics getAnalytics(String period) {
        // Return usage statistics and trends
        return new RateLimitAnalytics(/* analytics data */);
    }
}
```

**Rate Limit Status Model:**
```java
public class RateLimitStatus {
    private final int remainingMinute;
    private final int remainingDaily;
    private final int remainingMonthly;
    private final boolean canMakeRequest;
    private final long nextResetTime;
    
    public boolean canMakeRequest() {
        return remainingMinute > 0 && remainingDaily > 0 && remainingMonthly > 0;
    }
    
    public String getStatusMessage() {
        if (remainingMinute <= 0) return "Minute limit exceeded";
        if (remainingDaily <= 0) return "Daily limit exceeded";
        if (remainingMonthly <= 0) return "Monthly limit exceeded";
        return "Rate limit OK";
    }
}
```

### 7. Configuration Management

**Required Configuration Properties:**
```properties
# Box Configuration
box.clientId=${BOX_CLIENT_ID}
box.clientSecret=${BOX_CLIENT_SECRET}
box.enterpriseId=${BOX_ENTERPRISE_ID}
box.folderId=${BOX_SOURCE_FOLDER_ID}
box.api.rateLimit.minute=10
box.api.rateLimit.daily=10000
box.api.rateLimit.monthly=100000

# SpringCM Configuration
springcm.clientId=${SPRINGCM_CLIENT_ID}
springcm.clientSecret=${SPRINGCM_CLIENT_SECRET}
springcm.folderId=${SPRINGCM_TARGET_FOLDER_ID}
springcm.endpoint=https://apiuploaduatna11.springcm.com/v2

# Transfer Configuration
transfer.batchSize=10
transfer.maxFileSize=100MB
transfer.retryAttempts=3

# Rate Limit Tracking
rateLimit.redis.host=${REDIS_HOST}
rateLimit.redis.port=${REDIS_PORT}
rateLimit.redis.password=${REDIS_PASSWORD}
rateLimit.tracking.enabled=true
rateLimit.tracking.precision=minute

# Limit Consumption Settings
box.limitConsumption.enabled=true
box.limitConsumption.dailyThreshold=100
box.limitConsumption.monthlyThreshold=1000
box.limitConsumption.prefetchEnabled=true
box.limitConsumption.maintenanceEnabled=true
box.limitConsumption.dailyCron=0 0 23 * * ?
box.limitConsumption.monthlyCron=0 0 0 1 * ?
```

### 8. Implementation Phases

## Implementation Roadmap

```mermaid
gantt
    title Box to SpringCM Transfer Implementation Timeline
    dateFormat  YYYY-MM-DD
    section Phase 1: Infrastructure
    Redis Setup           :done, redis, 2024-01-01, 3d
    Rate Limit Manager    :done, ratelimit, 2024-01-04, 5d
    Task Manager          :done, taskmgr, 2024-01-09, 4d
    
    section Phase 2: Core Transfer
    Single File Route     :active, single, 2024-01-13, 5d
    SpringCM Integration  :springcm, 2024-01-18, 4d
    Error Handling        :error, 2024-01-22, 3d
    
    section Phase 3: Async Processing
    Folder Transfer Route :folder, 2024-01-25, 6d
    Task Status API       :status, 2024-01-31, 3d
    Background Processing :bg, 2024-02-03, 5d
    
    section Phase 4: Optimization
    Rate Limit Consumption:consume, 2024-02-08, 4d
    Batch Processing     :batch, 2024-02-12, 3d
    Performance Tuning   :perf, 2024-02-15, 3d
    
    section Phase 5: Monitoring
    Logging & Metrics    :monitor, 2024-02-18, 4d
    Health Checks        :health, 2024-02-22, 2d
    Alerting System      :alert, 2024-02-24, 3d
    
    section Phase 6: Advanced Features
    Webhook Support      :webhook, 2024-02-27, 4d
    Load Balancing       :loadbal, 2024-03-03, 3d
    Analytics Dashboard   :analytics, 2024-03-06, 5d
```

**Phase 1: Rate Limit Infrastructure**
- Implement Redis-based rate limit tracking system
- Create BoxRateLimitManager component
- Set up Redis data structures and TTL management
- Implement basic rate limit checking and consumption

**Phase 2: Core Transfer Logic**
- Implement basic Box file download with rate limit integration
- Implement SpringCM file upload
- Add rate limit-aware error handling
- Create transfer queue with rate limit prioritization

**Phase 3: Cron-based Limit Consumption**
- Implement daily limit consumption cron job
- Implement monthly limit consumption cron job
- Add smart consumption strategies (pre-fetching, maintenance)
- Create limit consumption analytics and reporting

**Phase 4: Advanced Rate Limiting & Optimization**
- Implement sliding window rate limiting
- Add batch processing capabilities with rate limit awareness
- Optimize for large file transfers with limit management
- Add rate limit prediction and optimization

**Phase 5: Monitoring & Reliability**
- Add comprehensive logging and monitoring for rate limits
- Implement retry mechanisms with exponential backoff
- Add health checks and alerts for rate limit violations
- Create rate limit dashboards and analytics

**Phase 6: Advanced Features**
- Add file filtering and transformation with rate limit consideration
- Implement incremental sync capabilities
- Add webhook support for real-time transfers
- Implement rate limit-based load balancing

### 9. Security Considerations

**Data Protection:**
- Encrypt sensitive configuration data
- Use secure token storage
- Implement audit logging for file transfers
- Validate file types and sizes

**Access Control:**
- Implement proper authentication for both APIs
- Use least privilege principle for API access
- Regular token rotation and validation

### 10. Testing Strategy

**Unit Tests:**
- Test individual components (download, upload, rate limiting)
- Mock external API responses
- Test error scenarios and edge cases

**Integration Tests:**
- Test end-to-end transfer process
- Validate rate limiting behavior
- Test with actual Box and SpringCM APIs (staging environment)

**Performance Tests:**
- Test with large files and high volumes
- Validate rate limiting effectiveness
- Measure transfer throughput and latency

### 11. Deployment Considerations

**Environment Configuration:**
- Separate configurations for dev/staging/production
- Environment-specific API endpoints and credentials
- Configurable rate limits per environment

**Monitoring Setup:**
- Configure logging aggregation
- Set up alerts for failures and rate limits
- Monitor API quota usage

## Conclusion

This implementation leverages existing Medley Route patterns and components while adding new functionality for Box to SpringCM transfers. The design emphasizes reliability, rate limit compliance, and maintainability while following established architectural patterns in the codebase.

The phased approach allows for incremental development and testing, ensuring each component is thoroughly validated before moving to the next phase.

## Complete System Flow Summary

```mermaid
flowchart TD
    Start([Client Request]) --> Type{Transfer Type?}
    
    Type -->|Single File| SingleFlow[Single File Flow]
    Type -->|Folder| FolderFlow[Folder Transfer Flow]
    
    SingleFlow --> Validate1[Validate Request]
    Validate1 --> RateCheck1[Check Rate Limits]
    RateCheck1 -->|OK| Download1[Download from Box]
    RateCheck1 -->|Exceeded| Error1[Return 429 Error]
    
    Download1 --> Upload1[Upload to SpringCM]
    Upload1 --> Consume1[Consume Rate Limit]
    Consume1 --> Success1[Return Success]
    
    FolderFlow --> Validate2[Validate Request]
    Validate2 --> CreateTask[Create Transfer Task]
    CreateTask --> TaskID[Return Task ID]
    TaskID --> Background[Start Background Processing]
    
    Background --> GetFiles[Get Folder Contents]
    GetFiles --> ProcessFiles[Process Each File]
    
    ProcessFiles --> RateCheck2{Rate Limit OK?}
    RateCheck2 -->|OK| Download2[Download File]
    RateCheck2 -->|Exceeded| QueueRetry[Queue for Retry]
    
    Download2 --> Upload2[Upload to SpringCM]
    Upload2 --> UpdateProgress[Update Progress]
    UpdateProgress --> MoreFiles{More Files?}
    
    MoreFiles -->|Yes| ProcessFiles
    MoreFiles -->|No| Complete[Mark Complete]
    
    QueueRetry --> RetryLater[Process Later]
    RetryLater --> ProcessFiles
    
    DailyCron[Daily Cron Job] --> CheckDaily[Check Daily Limits]
    CheckDaily --> ConsumeDaily[Consume Remaining Limits]
    
    MonthlyCron[Monthly Cron Job] --> CheckMonthly[Check Monthly Limits]
    CheckMonthly --> ConsumeMonthly[Consume Remaining Limits]
    
    Monitor[Monitoring] --> Alerts[Alerts & Dashboards]
    
    style Start fill:#e1f5fe
    style Success1 fill:#c8e6c9
    style Complete fill:#c8e6c9
    style Error1 fill:#ffcdd2
    style QueueRetry fill:#fff3e0
```
