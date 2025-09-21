package com.distributedkv.distributedkvstore.service;
import com.distributedkv.distributedkvstore.cache.LRUCache;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Service
public class SlaveService {
    
    @Autowired
    private LRUCache cache;
    
    @Value("${server.port}")
    private int port;

    public String getSlaveId() {
        return "slave-" + port;
    }

    public CompletableFuture<String> getKey(String key) {
        return CompletableFuture.supplyAsync(() -> {
            String value = cache.get(key);
            return value != null ? value : "Key not found";
        });
    }

    public CompletableFuture<String> setKey(String key, String value) {
        return CompletableFuture.supplyAsync(() -> {
            cache.set(key, value);
            return "Key set successfully on " + getSlaveId();
        });
    }

    public CompletableFuture<String> popKey(String key) {
        return CompletableFuture.supplyAsync(() -> {
            String value = cache.pop(key);
            return value != null ? value : "Key not found";
        });
    }

    public Map<String, String> getAllData() {
        return cache.getAllData();
    }

    public void clearCache() {
        cache.clear();
    }
}
