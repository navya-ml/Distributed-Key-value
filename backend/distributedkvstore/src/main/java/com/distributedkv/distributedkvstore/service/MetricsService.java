package com.distributedkv.distributedkvstore.service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

@Service
@Profile("master")
public class MetricsService {
    
    @Autowired
    private MasterService masterService;
    
    @Autowired
    private HeartbeatService heartbeatService;
    
    @Autowired
    private LoadBalancerService loadBalancerService;
    
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong successfulRequests = new AtomicLong(0);
    private final AtomicLong failedRequests = new AtomicLong(0);
    private final long startTime = System.currentTimeMillis();

    public void recordRequest(boolean success) {
        totalRequests.incrementAndGet();
        if (success) {
            successfulRequests.incrementAndGet();
        } else {
            failedRequests.incrementAndGet();
        }
    }

    public Map<String, Object> getSystemMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        
        // Request metrics
        long total = totalRequests.get();
        long successful = successfulRequests.get();
        long failed = failedRequests.get();
        
        metrics.put("totalRequests", total);
        metrics.put("successfulRequests", successful);
        metrics.put("failedRequests", failed);
        metrics.put("successRate", total > 0 ? (double) successful / total * 100 : 0);
        
        // System metrics
        metrics.put("uptime", System.currentTimeMillis() - startTime);
        metrics.put("activeSlaves", masterService.getSlaves().size());
        metrics.put("lastHeartbeats", heartbeatService.getLastHeartbeats());
        metrics.put("loadStatistics", loadBalancerService.getLoadStatistics());
        
        // Performance metrics
        Runtime runtime = Runtime.getRuntime();
        metrics.put("memoryUsed", runtime.totalMemory() - runtime.freeMemory());
        metrics.put("memoryTotal", runtime.totalMemory());
        metrics.put("memoryMax", runtime.maxMemory());
        
        return metrics;
    }

    public void resetMetrics() {
        totalRequests.set(0);
        successfulRequests.set(0);
        failedRequests.set(0);
        loadBalancerService.resetStatistics();
    }
}