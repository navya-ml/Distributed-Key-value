package com.distributedkv.distributedkvstore.controller;
import com.distributedkv.distributedkvstore.hash.ConsistentHashing;
import com.distributedkv.distributedkvstore.service.*;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/api/master")
@CrossOrigin(origins = "*")
// @ConditionalOnProperty(name = "app.node.type", havingValue = "master")
@Profile("master")
public class EnhancedMasterController {
    private final long appStartTime = System.currentTimeMillis();

    @Autowired
    private MasterService masterService;
    
    @Autowired
    private QuorumService quorumService;
    
    @Autowired
    private ReplicationService replicationService;
    
    @Autowired
    private LoadBalancerService loadBalancerService;
    
    @Autowired
    private HeartbeatService heartbeatService;
    @Autowired
    private ConsistentHashing ch;

    @Autowired
private RequestCounter requestCounter;
    // Basic operations
     @GetMapping("/getKey")
    public CompletableFuture<ResponseEntity<String>> getKey(
            @RequestParam(required = false) String key) {
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key parameter is required")
            );
        }
        
        return masterService.getKey(key.trim())
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @PostMapping("/setKey")
    public CompletableFuture<ResponseEntity<String>> setKey(
            @RequestParam(required = false) String key, 
            @RequestParam(required = false) String value) {
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key parameter is required")
            );
        }
        
        final String safeValue = (value == null) ? "" : value;
        
        return masterService.setKey(key.trim(), safeValue)
         .thenCompose(result -> replicationService.replicateKey(key.trim(), safeValue)
            .thenApply(repResult -> result) // Return original master result
        )
            .thenApply(result -> ResponseEntity.ok(result));
    }



    // Quorum operations
    @PostMapping("/setKeyQuorum")
    public CompletableFuture<ResponseEntity<String>> setKeyWithQuorum(@RequestParam String key, @RequestParam String value) {
        return quorumService.setWithQuorum(key, value)
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @GetMapping("/getKeyQuorum")
    public CompletableFuture<ResponseEntity<String>> getKeyWithQuorum(@RequestParam String key) {
        return quorumService.getWithQuorum(key)
            .thenApply(result -> ResponseEntity.ok(result));
    }

    // Replication operations
    @PostMapping("/replicateKey")
    public CompletableFuture<ResponseEntity<String>> replicateKey(@RequestParam String key, @RequestParam String value) {
        return replicationService.replicateKey(key, value)
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @GetMapping("/replicas")
    public ResponseEntity<Set<String>> getKeyReplicas(@RequestParam String key) {
        return ResponseEntity.ok(replicationService.getReplicaSlaves(key));
    }

    // Slave management
    @PostMapping("/addSlave")
    public ResponseEntity<String> addSlave(@RequestParam String slaveId, @RequestParam String slaveUrl) {
        masterService.addSlave(slaveId, slaveUrl);
        return ResponseEntity.ok("Slave added successfully: " + slaveId);
    }

    @DeleteMapping("/removeSlave")
    public ResponseEntity<String> removeSlave(@RequestParam String slaveId) {
        masterService.removeSlave(slaveId);
        return ResponseEntity.ok("Slave removed successfully: " + slaveId);
    }

    @GetMapping("/slaves")
    public ResponseEntity<Set<String>> getSlaves() {
        return ResponseEntity.ok(masterService.getSlaves());
    }

    @GetMapping("/slave-data")
    public ResponseEntity<Map<String, Object>> getSlaveData(@RequestParam String slaveId) {
        return ResponseEntity.ok(masterService.getSlaveData(slaveId));
    }

    // Monitoring and statistics
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> healthInfo = new HashMap<>();
        healthInfo.put("status", "healthy");
        healthInfo.put("slaves", masterService.getSlaves().size());
        healthInfo.put("timestamp", System.currentTimeMillis());
        healthInfo.put("lastHeartbeats", heartbeatService.getLastHeartbeats());
        healthInfo.put("failureCounts", heartbeatService.getFailureCounts());
        return ResponseEntity.ok(healthInfo);
    }

    // @GetMapping("/stats")
    // public ResponseEntity<Map<String, Object>> getStatistics() {
    //     Map<String, Object> stats = new HashMap<>();
    //     stats.put("loadStatistics", ch.getLoadStatistics());
    //     stats.put("replications", replicationService.getAllReplications());
    //     stats.put("slaves", masterService.getSlaves());
    //     stats.put("timestamp", System.currentTimeMillis());
    //     return ResponseEntity.ok(stats);
    // }

    @GetMapping("/stats")
public ResponseEntity<Map<String, Object>> getStatistics() {
   
    Map<String, Object> stats = new HashMap<>();

    // Track total requests (you’ll need to maintain counters in a service or interceptor)
    stats.put("totalRequests", requestCounter.getTotal());
    stats.put("successfulRequests", requestCounter.getSuccess());
    stats.put("failedRequests", requestCounter.getFailure());

    int total = requestCounter.getTotal();
    int success = requestCounter.getSuccess();
    stats.put("successRate", total == 0 ? 0 : (success * 100.0 / total));

    // Uptime
    stats.put("uptime", System.currentTimeMillis() - appStartTime);

    // Active slaves
    stats.put("activeSlaves", masterService.getSlaves().size());

    // JVM memory stats
    Runtime runtime = Runtime.getRuntime();
    stats.put("memoryUsed", (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024));
    stats.put("memoryTotal", runtime.totalMemory() / (1024 * 1024));

    // Extra info
    stats.put("loadStatistics", ch.getLoadStatistics());
    stats.put("replications", replicationService.getAllReplications());
    stats.put("slaves", masterService.getSlaves());
    stats.put("timestamp", System.currentTimeMillis());

    return ResponseEntity.ok(stats);
}


    @PostMapping("/resetStats")
    public ResponseEntity<String> resetStatistics() {
        loadBalancerService.resetStatistics();
        return ResponseEntity.ok("Statistics reset successfully");
    }

   
@PostMapping("/bulkSet")
public CompletableFuture<ResponseEntity<Map<String, String>>> bulkSetKeys(@RequestBody Map<String, String> keyValueMap) {
    Map<String, String> results = new ConcurrentHashMap<>();
    List<CompletableFuture<Void>> futures = keyValueMap.entrySet().stream()
        .map(entry -> masterService.setKey(entry.getKey(), entry.getValue())
            .thenAccept(result -> results.put(entry.getKey(), result))
            .exceptionally(ex -> {
                results.put(entry.getKey(), "Error: " + ex.getMessage());
                return null;
            }))
        .toList();

    return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .thenApply(v -> ResponseEntity.ok(results));
}





    @PostMapping("/bulkGet")
    public CompletableFuture<ResponseEntity<Map<String, String>>> bulkGetKeys(@RequestBody Set<String> keys) {
        Map<String, String> results = new HashMap<>();
        
        return CompletableFuture.supplyAsync(() -> {
            keys.forEach(key -> {
                try {
                    String result = masterService.getKey(key).get();
                    results.put(key, result);
                } catch (Exception e) {
                    results.put(key, "Error: " + e.getMessage());
                }
            });
            return ResponseEntity.ok(results);
        });
    }
}