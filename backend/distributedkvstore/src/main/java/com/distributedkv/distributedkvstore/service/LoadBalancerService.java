package com.distributedkv.distributedkvstore.service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@Profile("master")
public class LoadBalancerService {
    
    @Autowired
    private MasterService masterService;
    
    private final Map<String, AtomicInteger> slaveLoadCounts = new HashMap<>();
    private final Random random = new Random();

    public String selectSlaveForRead() {
        Set<String> slaves = masterService.getSlaves();
        if (slaves.isEmpty()) {
            return null;
        }
        
        // Round-robin selection for reads
        List<String> slaveList = new ArrayList<>(slaves);
        return slaveList.get(random.nextInt(slaveList.size()));
    }

    public String selectSlaveForWrite(String key) {
        // Use consistent hashing for writes to ensure data locality
        Set<String> slaves = masterService.getSlaves();
        if (slaves.isEmpty()) {
            return null;
        }
        
        // Simple hash-based selection (consistent hashing is handled in MasterService)
        int hash = Math.abs(key.hashCode());
        List<String> slaveList = new ArrayList<>(slaves);
        return slaveList.get(hash % slaveList.size());
    }

    public void recordOperation(String slaveId) {
        slaveLoadCounts.computeIfAbsent(slaveId, k -> new AtomicInteger(0)).incrementAndGet();
    }

    public Map<String, Integer> getLoadStatistics() {
        Map<String, Integer> stats = new HashMap<>();
        slaveLoadCounts.forEach((k, v) -> stats.put(k, v.get()));
        return stats;
    }

    public void resetStatistics() {
        slaveLoadCounts.clear();
    }
}