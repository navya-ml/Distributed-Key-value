package com.distributedkv.distributedkvstore.service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

@Service
// @ConditionalOnProperty(name = "app.node.type", havingValue = "master")
@Profile("master")
public class HeartbeatService {
    
    @Autowired
    private MasterService masterService;
    
    private final RestTemplate restTemplate = new RestTemplate();
    private final Map<String, AtomicInteger> failureCount = new ConcurrentHashMap<>();
    private final Map<String, Long> lastHeartbeat = new ConcurrentHashMap<>();
    private final int maxFailures = 3;

    @Scheduled(fixedRate = 15000) // Every 15 seconds
    public void performHeartbeat() {
        Set<String> slaves = masterService.getSlaves();
        long currentTime = System.currentTimeMillis();
        
        for (String slaveId : slaves) {
            checkSlaveHealth(slaveId, currentTime);
        }
    }

    private void checkSlaveHealth(String slaveId, long currentTime) {
        try {
            String slaveUrl = getSlaveUrl(slaveId);
            String response = restTemplate.getForObject(slaveUrl + "/health", String.class);
            
            if (response != null && response.contains("healthy")) {
                // Slave is healthy
                failureCount.put(slaveId, new AtomicInteger(0));
                lastHeartbeat.put(slaveId, currentTime);
                System.out.println("💓 Heartbeat OK for " + slaveId);
            } else {
                handleSlaveFailure(slaveId);
            }
        } catch (Exception e) {
            handleSlaveFailure(slaveId);
        }
    }

    private void handleSlaveFailure(String slaveId) {
        AtomicInteger count = failureCount.computeIfAbsent(slaveId, k -> new AtomicInteger(0));
        int failures = count.incrementAndGet();
        
        System.out.println("💔 Heartbeat failed for " + slaveId + " (failures: " + failures + ")");
        
        if (failures >= maxFailures) {
            System.out.println("🚨 Removing failed slave: " + slaveId);
            masterService.removeSlave(slaveId);
            failureCount.remove(slaveId);
            lastHeartbeat.remove(slaveId);
        }
    }

    private String getSlaveUrl(String slaveId) {
        String port = slaveId.contains("-") ? slaveId.split("-")[1] : "5001";
        return "http://localhost:" + port;
    }

    public Map<String, Long> getLastHeartbeats() {
        return new ConcurrentHashMap<>(lastHeartbeat);
    }

    public Map<String, Integer> getFailureCounts() {
        Map<String, Integer> counts = new ConcurrentHashMap<>();
        failureCount.forEach((k, v) -> counts.put(k, v.get()));
        return counts;
    }
}