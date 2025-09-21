package com.distributedkv.distributedkvstore.hash;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Component
// @ConditionalOnProperty(name = "app.node.type", havingValue = "master")
public class ConsistentHashing {
    private final int virtualNodes = 150;
    private final TreeMap<Long, String> hashRing = new TreeMap<>();
    private final Map<String, Set<String>> slaveKeys = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
     private final Map<String, AtomicInteger> operationCounts = new ConcurrentHashMap<>();

    public void addSlave(String slaveId) {
        lock.writeLock().lock();
        try {
            slaveKeys.put(slaveId, ConcurrentHashMap.newKeySet());
            operationCounts.put(slaveId, new AtomicInteger(0));
            for (int i = 0; i < virtualNodes; i++) {
                long hash = hash(slaveId + ":" + i);
                hashRing.put(hash, slaveId);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public void removeSlave(String slaveId) {
        lock.writeLock().lock();
        try {
            slaveKeys.remove(slaveId);
            operationCounts.remove(slaveId);
            Iterator<Map.Entry<Long, String>> iterator = hashRing.entrySet().iterator();
            while (iterator.hasNext()) {
                if (iterator.next().getValue().equals(slaveId)) {
                    iterator.remove();
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String getSlave(String key) {
        lock.readLock().lock();
        try {
            if (hashRing.isEmpty()) {
                return null;
            }
            
            long keyHash = hash(key);
            Map.Entry<Long, String> entry = hashRing.ceilingEntry(keyHash);
            
            if (entry == null) {
                entry = hashRing.firstEntry();
            }
            
            String slaveId = entry.getValue();
            slaveKeys.get(slaveId).add(key);
            operationCounts.computeIfAbsent(slaveId, k -> new AtomicInteger(0)).incrementAndGet();
            return slaveId;
        } finally {
            lock.readLock().unlock();
        }
    }

    public Set<String> getSlaveKeys(String slaveId) {
        return slaveKeys.getOrDefault(slaveId, new HashSet<>());
    }

    public Set<String> getAllSlaves() {
        return new HashSet<>(slaveKeys.keySet());
    }

    public Map<String, Integer> getLoadStatistics() {
        Map<String, Integer> stats = new HashMap<>();
        operationCounts.forEach((slave, count) -> stats.put(slave, count.get()));
        return stats;
    }
    private long hash(String input) {
        try {
            MessageDigest md = MessageDigest.getInstance("MD5");
            byte[] digest = md.digest(input.getBytes());
            long hash = 0;
            for (int i = 0; i < 8; i++) {
                hash = (hash << 8) | (digest[i] & 0xFF);
            }
            return Math.abs(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("MD5 algorithm not available", e);
        }
    }
}
