package com.distributedkv.distributedkvstore.cache;

import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Component
public class LRUCache {
    private final int capacity;
    private final Map<String, String> cache;
    private final LinkedList<String> lruOrder;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    public LRUCache() {
        this.capacity = 1000;
        this.cache = new ConcurrentHashMap<>();
        this.lruOrder = new LinkedList<>();
    }

    public void set(String key, String value) {
        lock.writeLock().lock();
        try {
            if (cache.containsKey(key)) {
                lruOrder.remove(key);
            } else if (cache.size() >= capacity) {
                String oldestKey = lruOrder.removeFirst();
                cache.remove(oldestKey);
            }
            
            cache.put(key, value);
            lruOrder.addLast(key);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String get(String key) {
        lock.writeLock().lock();
        try {
            if (!cache.containsKey(key)) {
                return null;
            }
            
            lruOrder.remove(key);
            lruOrder.addLast(key);
            return cache.get(key);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public String pop(String key) {
        lock.writeLock().lock();
        try {
            if (!cache.containsKey(key)) {
                return null;
            }
            
            lruOrder.remove(key);
            return cache.remove(key);
        } finally {
            lock.writeLock().unlock();
        }
    }

    public Map<String, String> getAllData() {
        lock.readLock().lock();
        try {
            return new HashMap<>(cache);
        } finally {
            lock.readLock().unlock();
        }
    }

    public void clear() {
        lock.writeLock().lock();
        try {
            cache.clear();
            lruOrder.clear();
        } finally {
            lock.writeLock().unlock();
        }
    }
}
