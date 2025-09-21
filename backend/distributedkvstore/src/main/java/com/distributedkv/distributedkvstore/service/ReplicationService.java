package com.distributedkv.distributedkvstore.service;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Profile("master")
public class ReplicationService {
    
    @Autowired
    private MasterService masterService;
    
    private final RestTemplate restTemplate = new RestTemplate();
    private final Map<String, Set<String>> keyReplicationMap = new ConcurrentHashMap<>();
    private final int replicationFactor = 2; // Each key is stored on 2 slaves

    @Async
    public CompletableFuture<String> replicateKey(String key, String value) {
        return CompletableFuture.supplyAsync(() -> {
            Set<String> availableSlaves = masterService.getSlaves();
            
            if (availableSlaves.size() < replicationFactor) {
                return "Insufficient slaves for replication";
            }
            
            List<String> targetSlaves = selectReplicationTargets(availableSlaves, key);
            int successfulReplications = 0;
            Set<String> replicatedSlaves = new HashSet<>();
            
            for (String slaveId : targetSlaves) {
                try {
                    String slaveUrl = getSlaveUrl(slaveId);
                    String response = restTemplate.postForObject(
                        slaveUrl + "/api/slave/setKey?key=" + key + "&value=" + value,null, String.class);
                    
                    if (response != null && response.contains("successfully")) {
                        successfulReplications++;
                        replicatedSlaves.add(slaveId);
                    }
                } catch (Exception e) {
                    System.err.println("Replication failed to " + slaveId + ": " + e.getMessage());
                }
            }
            
            if (successfulReplications > 0) {
                keyReplicationMap.put(key, replicatedSlaves);
                return "Key replicated successfully to " + successfulReplications + " slaves";
            } else {
                return "Replication failed";
            }
        });
    }

    private List<String> selectReplicationTargets(Set<String> availableSlaves, String key) {
        List<String> slaves = new ArrayList<>(availableSlaves);
        
        // Use consistent hashing to determine primary replicas
        Collections.sort(slaves); // Ensure consistent ordering
        int startIndex = Math.abs(key.hashCode()) % slaves.size();
        
        List<String> targets = new ArrayList<>();
        for (int i = 0; i < Math.min(replicationFactor, slaves.size()); i++) {
            int index = (startIndex + i) % slaves.size();
            targets.add(slaves.get(index));
        }
        
        return targets;
    }

    public Set<String> getReplicaSlaves(String key) {
        return keyReplicationMap.getOrDefault(key, new HashSet<>());
    }

    private String getSlaveUrl(String slaveId) {
        String port = slaveId.contains("-") ? slaveId.split("-")[1] : "5001";
        return "http://localhost:" + port;
    }

    public void removeKeyReplicas(String key) {
        keyReplicationMap.remove(key);
    }

    public Map<String, Set<String>> getAllReplications() {
        return new HashMap<>(keyReplicationMap);
    }
}
