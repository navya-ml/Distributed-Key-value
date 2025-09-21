package com.distributedkv.distributedkvstore.service;
import com.distributedkv.distributedkvstore.hash.ConsistentHashing;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.client.ResourceAccessException;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Service
// @ConditionalOnProperty(name = "app.node.type", havingValue = "master")
@Profile("master")
public class MasterService {
    
    @Autowired
    private ConsistentHashing consistentHashing;
    
    private final Map<String, String> slaves = new ConcurrentHashMap<>();
    private final RestTemplate restTemplate = new RestTemplate();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    
    public MasterService() {
        System.out.println("🔧 Initializing Master Service (Master Node Only)...");
    }

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        System.out.println("🔧 Master Service ready, will discover slaves in 5 seconds...");
        // Auto-discover slaves after startup
        new Thread(() -> {
            try {
                Thread.sleep(5000); // Wait for slaves to start
                discoverSlaves();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).start();
    }

    private void discoverSlaves() {
        System.out.println("🔍 Discovering available slaves...");
        
        // Try to discover slaves on common ports
        int[] slavePorts = {5001, 5002, 5003, 5004, 5005};
        
        for (int port : slavePorts) {
            String slaveId = "slave-" + port;
            String slaveUrl = "http://localhost:" + port;
            
            try {
                String response = restTemplate.getForObject(slaveUrl + "/api/slave/health", String.class);
                if (response != null && response.contains("healthy")) {
                    addSlave(slaveId, slaveUrl);
                }
            } catch (Exception e) {
                // Slave not available, skip silently
                System.out.println("🔍 No slave found on port " + port);
            }
        }
        
        if (slaves.isEmpty()) {
            System.out.println("⚠️ No slaves discovered. Start slave nodes and manually add them via API.");
        }
    }

    @Async
    public CompletableFuture<String> getKey(String key) {
        return CompletableFuture.supplyAsync(() -> {
            if (slaves.isEmpty()) {
                return "No slaves available. Please add slave nodes first.";
            }
            
            lock.readLock().lock();
            try {
                String slaveId = consistentHashing.getSlave(key);
                if (slaveId == null || !slaves.containsKey(slaveId)) {
                    return "No suitable slave found for key: " + key;
                }
                
                String slaveUrl = slaves.get(slaveId);
                try {
                    String response = restTemplate.getForObject(
                        slaveUrl + "/api/slave/getKey?key=" + key, String.class);
                    return response != null ? response : "Key not found";
                } catch (Exception e) {
                    return redirectToAnotherSlave(key, "get");
                }
            } finally {
                lock.readLock().unlock();
            }
        });
    }

    @Async
    public CompletableFuture<String> setKey(String key, String value) {
        return CompletableFuture.supplyAsync(() -> {
            if (slaves.isEmpty()) {
                return "No slaves available. Please add slave nodes first.";
            }
            
            lock.readLock().lock();
            try {
                String slaveId = consistentHashing.getSlave(key);
                if (slaveId == null || !slaves.containsKey(slaveId)) {
                    return "No suitable slave found for key: " + key;
                }
                
                String slaveUrl = slaves.get(slaveId);
                try {
                    String response = restTemplate.postForObject(
                        slaveUrl + "/api/slave/setKey?key=" + key + "&value=" + value, 
                        null, String.class);
                    return response != null ? response : "Failed to set key";
                } catch (Exception e) {
                    return redirectToAnotherSlave(key, "set", value);
                }
            } finally {
                lock.readLock().unlock();
            }
        });
    }

    public void addSlave(String slaveId, String slaveUrl) {
        lock.writeLock().lock();
        try {
            slaves.put(slaveId, slaveUrl);
            consistentHashing.addSlave(slaveId);
            System.out.println("✅ Added slave: " + slaveId + " at " + slaveUrl);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void removeSlave(String slaveId) {
        lock.writeLock().lock();
        try {
            if (slaves.containsKey(slaveId)) {
                slaves.remove(slaveId);
                consistentHashing.removeSlave(slaveId);
                System.out.println("🗑️ Removed slave: " + slaveId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private String redirectToAnotherSlave(String key, String operation, String... value) {
        for (String slaveId : slaves.keySet()) {
            try {
                String slaveUrl = slaves.get(slaveId);
                if ("get".equals(operation)) {
                    return restTemplate.getForObject(slaveUrl + "/api/slave/getKey?key=" + key, String.class);
                } else if ("set".equals(operation) && value.length > 0) {
                    return restTemplate.postForObject(
                        slaveUrl + "/api/slave/setKey?key=" + key + "&value=" + value[0], 
                        null, String.class);
                }
            } catch (Exception e) {
                // Try next slave
            }
        }
        return "All slaves are unreachable";
    }

    public Set<String> getSlaves() {
        return new HashSet<>(slaves.keySet());
    }

    public Map<String, Object> getSlaveData(String slaveId) {
        if (!slaves.containsKey(slaveId)) {
            return Collections.emptyMap();
        }
        
        String slaveUrl = slaves.get(slaveId);
        try {
            return restTemplate.getForObject(slaveUrl + "/api/slave/getAllData", Map.class);
        } catch (Exception e) {
            return Collections.emptyMap();
        }
    }
}
