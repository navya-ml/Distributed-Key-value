package com.distributedkv.distributedkvstore.controller;
import com.distributedkv.distributedkvstore.service.SlaveService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

@RestController
@RequestMapping("/api/slave")
@CrossOrigin(origins = "*")
public class SlaveController {

    @Autowired
    private SlaveService slaveService;

    @GetMapping("/getKey")
    public CompletableFuture<ResponseEntity<String>> getKey(
            @RequestParam(required = false) String key) {
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key parameter is required")
            );
        }
        
        return slaveService.getKey(key.trim())
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @PostMapping("/setKey")
    public CompletableFuture<ResponseEntity<String>> setKey(
            @RequestParam(required = false) String key, 
            @RequestParam(required = false) String value) {
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key parameter is required")
            );
        }
        
        if (value == null) {
            value = ""; // Allow empty values
        }
        
        return slaveService.setKey(key.trim(), value)
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @DeleteMapping("/pop")
    public CompletableFuture<ResponseEntity<String>> popKey(
            @RequestParam(required = false) String key) {
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key parameter is required")
            );
        }
        
        return slaveService.popKey(key.trim())
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @GetMapping("/getAllData")
    public ResponseEntity<Map<String, String>> getAllData() {
        return ResponseEntity.ok(slaveService.getAllData());
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Slave " + slaveService.getSlaveId() + " is healthy");
    }

    @PostMapping("/clear")
    public ResponseEntity<String> clearCache() {
        slaveService.clearCache();
        return ResponseEntity.ok("Cache cleared for " + slaveService.getSlaveId());
    }

    // Alternative endpoints that accept JSON body
    @PostMapping("/setKeyJson")
    public CompletableFuture<ResponseEntity<String>> setKeyJson(@RequestBody Map<String, String> request) {
        String key = request.get("key");
        String value = request.get("value");
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key is required")
            );
        }
        
        if (value == null) {
            value = "";
        }
        
        return slaveService.setKey(key.trim(), value)
            .thenApply(result -> ResponseEntity.ok(result));
    }

    @PostMapping("/getKeyJson")
    public CompletableFuture<ResponseEntity<String>> getKeyJson(@RequestBody Map<String, String> request) {
        String key = request.get("key");
        
        if (key == null || key.trim().isEmpty()) {
            return CompletableFuture.completedFuture(
                ResponseEntity.badRequest().body("Key is required")
            );
        }
        
        return slaveService.getKey(key.trim())
            .thenApply(result -> ResponseEntity.ok(result));
    }
}
