package com.distributedkv.distributedkvstore.socket;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.io.*;
import java.net.Socket;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Component
public class TcpSocketClient {
    
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final ExecutorService executorService = Executors.newFixedThreadPool(10);
    private final Map<String, Socket> connections = new ConcurrentHashMap<>();

    public CompletableFuture<Map<String, Object>> sendRequest(String host, int port, Map<String, Object> request) {
        return CompletableFuture.supplyAsync(() -> {
            String connectionKey = host + ":" + port;
            
            try {
                Socket socket = getOrCreateConnection(connectionKey, host, port);
                
                PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
                BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));
                
                // Send request
                out.println(objectMapper.writeValueAsString(request));
                
                // Read response
                String responseLine = in.readLine();
                if (responseLine != null) {
                    return objectMapper.readValue(responseLine, Map.class);
                } else {
                    throw new RuntimeException("No response received");
                }
                
            } catch (Exception e) {
                // Remove failed connection
                connections.remove(connectionKey);
                throw new RuntimeException("TCP request failed: " + e.getMessage());
            }
        }, executorService);
    }

    private Socket getOrCreateConnection(String connectionKey, String host, int port) throws IOException {
        Socket socket = connections.get(connectionKey);
        
        if (socket == null || socket.isClosed() || !socket.isConnected()) {
            socket = new Socket(host, port);
            connections.put(connectionKey, socket);
            System.out.println("🔗 Created TCP connection to " + connectionKey);
        }
        
        return socket;
    }

    public void closeAllConnections() {
        connections.values().forEach(socket -> {
            try {
                socket.close();
            } catch (IOException e) {
                System.err.println("Error closing socket: " + e.getMessage());
            }
        });
        connections.clear();
        executorService.shutdown();
    }

    // Utility method for quick requests
    public Map<String, Object> quickRequest(String host, int port, String operation, String key, String value) {
        Map<String, Object> request = new HashMap<>();
        request.put("operation", operation);
        request.put("key", key);
        if (value != null) {
            request.put("value", value);
        }
        
        try {
            return sendRequest(host, port, request).get();
        } catch (Exception e) {
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", e.getMessage());
            return errorResponse;
        }
    }
}
