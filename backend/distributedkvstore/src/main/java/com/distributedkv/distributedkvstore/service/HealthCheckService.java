package com.distributedkv.distributedkvstore.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Profile("master")
public class HealthCheckService {
    
    @Autowired
    private MasterService masterService;
    
    private final RestTemplate restTemplate = new RestTemplate();
    private final Set<String> downSlaves = ConcurrentHashMap.newKeySet();

    @Scheduled(fixedRate = 30000) // Check every 30 seconds
    public void performHealthCheck() {
        Set<String> slaves = masterService.getSlaves();
        
        for (String slaveId : slaves) {
            try {
                Map<String, Object> slaveData = masterService.getSlaveData(slaveId);
                if (slaveData.isEmpty() && downSlaves.add(slaveId)) {
                    System.out.println("Slave " + slaveId + " is down");
                }
            } catch (Exception e) {
                if (downSlaves.add(slaveId)) {
                    System.out.println("Slave " + slaveId + " health check failed: " + e.getMessage());
                }
            }
        }
        
        // Remove slaves that are back online from downSlaves set
        downSlaves.removeIf(slaveId -> {
            try {
                Map<String, Object> slaveData = masterService.getSlaveData(slaveId);
                return !slaveData.isEmpty();
            } catch (Exception e) {
                return false;
            }
        });
    }

    public Set<String> getDownSlaves() {
        return new HashSet<>(downSlaves);
    }
}

