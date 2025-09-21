package com.distributedkv.distributedkvstore.controller;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.messaging.handler.annotation.MessageMapping;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Controller;

import java.util.HashMap;
import java.util.Map;

@Controller
public class WebSocketController {

    @Autowired
    private SimpMessagingTemplate messagingTemplate;

    @MessageMapping("/operation")
    @SendTo("/topic/updates")
    public Map<String, Object> handleOperation(Map<String, Object> operation) {
        Map<String, Object> response = new HashMap<>();
        response.put("timestamp", System.currentTimeMillis());
        response.put("operation", operation.get("operation"));
        response.put("key", operation.get("key"));
        response.put("status", "processed");
        return response;
    }

    public void broadcastSlaveUpdate(String slaveId, String status) {
        Map<String, Object> update = new HashMap<>();
        update.put("type", "slave_update");
        update.put("slaveId", slaveId);
        update.put("status", status);
        update.put("timestamp", System.currentTimeMillis());
        
        messagingTemplate.convertAndSend("/topic/slave-updates", update);
    }

    public void broadcastKeyUpdate(String key, String value, String operation) {
        Map<String, Object> update = new HashMap<>();
        update.put("type", "key_update");
        update.put("key", key);
        update.put("value", value);
        update.put("operation", operation);
        update.put("timestamp", System.currentTimeMillis());
        
        messagingTemplate.convertAndSend("/topic/key-updates", update);
    }
}
