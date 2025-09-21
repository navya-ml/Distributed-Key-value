package com.distributedkv.distributedkvstore.service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
@Profile("master")
public class QuorumService {
    
    @Autowired
    private MasterService masterService;
    
    private final RestTemplate restTemplate = new RestTemplate();
    private final ExecutorService executorService = Executors.newFixedThreadPool(20);
    private final int replicationFactor = 3; // Number of nodes to replicate to

    public CompletableFuture<String> setWithQuorum(String key, String value) {
        return CompletableFuture.supplyAsync(() -> {
            Set<String> availableSlaves = masterService.getSlaves();
            
            if (availableSlaves.size() < 2) {
                return "Insufficient slaves for quorum consensus";
            }
            
            List<String> targetSlaves = selectTargetSlaves(availableSlaves, key);
            int requiredWrites = Math.max(1, targetSlaves.size() / 2 + 1); // Majority
            
            List<CompletableFuture<Boolean>> writeTasks = new ArrayList<>();
            
            for (String slaveId : targetSlaves) {
                CompletableFuture<Boolean> writeTask = CompletableFuture.supplyAsync(() -> {
                    try {
                        String slaveUrl = getSlaveUrl(slaveId);
                        String response = restTemplate.postForObject(
                            slaveUrl + "/api/slave/setKey?key=" + key + "&value=" + value, null,String.class);
                        return response != null && response.contains("successfully");
                    } catch (Exception e) {
                        System.err.println("Write failed to " + slaveId + ": " + e.getMessage());
                        return false;
                    }
                }, executorService);
                writeTasks.add(writeTask);
            }
            
            // Wait for all writes to complete
            int successfulWrites = 0;
            for (CompletableFuture<Boolean> task : writeTasks) {
                try {
                    if (task.get()) {
                        successfulWrites++;
                    }
                } catch (Exception e) {
                    System.err.println("Write task failed: " + e.getMessage());
                }
            }
            
            if (successfulWrites >= requiredWrites) {
                return "Key set successfully with quorum consensus (" + successfulWrites + "/" + targetSlaves.size() + " writes)";
            } else {
                return "Failed to achieve quorum consensus (" + successfulWrites + "/" + requiredWrites + " required)";
            }
        });
    }

    public CompletableFuture<String> getWithQuorum(String key) {
        return CompletableFuture.supplyAsync(() -> {
            Set<String> availableSlaves = masterService.getSlaves();
            
            if (availableSlaves.isEmpty()) {
                return "No slaves available";
            }
            
            List<String> targetSlaves = selectTargetSlaves(availableSlaves, key);
            Map<String, Integer> responses = new ConcurrentHashMap<>();
            List<CompletableFuture<String>> readTasks = new ArrayList<>();
            
            for (String slaveId : targetSlaves) {
                CompletableFuture<String> readTask = CompletableFuture.supplyAsync(() -> {
                    try {
                        String slaveUrl = getSlaveUrl(slaveId);
                        return restTemplate.getForObject(slaveUrl + "/api/slave/getKey?key=" + key, String.class);
                    } catch (Exception e) {
                        return null;
                    }
                }, executorService);
                readTasks.add(readTask);
            }
            
            // Collect responses
            for (CompletableFuture<String> task : readTasks) {
                try {
                    String response = task.get();
                    if (response != null && !response.contains("not found")) {
                        responses.put(response, responses.getOrDefault(response, 0) + 1);
                    }
                } catch (Exception e) {
                    // Ignore failed reads
                }
            }
            
            // Return the most common response (consensus)
            return responses.entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("Key not found");
        });
    }

    private List<String> selectTargetSlaves(Set<String> availableSlaves, String key) {
        List<String> slaves = new ArrayList<>(availableSlaves);
        Collections.shuffle(slaves); // Randomize for load distribution
        
        int targetCount = Math.min(replicationFactor, slaves.size());
        return slaves.subList(0, targetCount);
    }

    private String getSlaveUrl(String slaveId) {
        String port = slaveId.contains("-") ? slaveId.split("-")[1] : "5001";
        return "http://localhost:" + port;
    }
}
