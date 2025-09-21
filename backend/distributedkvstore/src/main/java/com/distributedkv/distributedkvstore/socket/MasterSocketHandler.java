package com.distributedkv.distributedkvstore.socket;
import com.distributedkv.distributedkvstore.service.MasterService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

@Component
@Profile( "master")
public class MasterSocketHandler implements CommandLineRunner {

    @Autowired
    private MasterService masterService;
    
    private final ExecutorService executorService = Executors.newFixedThreadPool(50);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private volatile ServerSocket serverSocket;
    private final long startTime = System.currentTimeMillis();
    private final AtomicInteger activeConnections = new AtomicInteger(0);
    private volatile boolean isRunning = false;

    @Override
    public void run(String... args) throws Exception {
        // Only start socket server for master node
        if (isMasterNode()) {
            System.out.println("🔧 Initializing Master Socket Handler...");
            new Thread(this::startSocketServer, "MasterSocketServer").start();
        } else {
            System.out.println("🔧 Skipping socket server (not master node)");
        }
    }

    private boolean isMasterNode() {
        // Check if this is master node based on port or profile
        String port = System.getProperty("server.port", "8080");
        String profile = System.getProperty("spring.profiles.active", "");
        
        return port.equals("8080") || profile.isEmpty() || profile.equals("master");
    }

    private void startSocketServer() {
        try {
            serverSocket = new ServerSocket(8888);
            isRunning = true;
            System.out.println("🚀 Master TCP Socket Server started on port 8888");
            
            while (isRunning && serverSocket != null && !serverSocket.isClosed()) {
                try {
                    Socket clientSocket = serverSocket.accept();
                    executorService.submit(() -> handleTcpClient(clientSocket));
                } catch (IOException e) {
                    if (isRunning && serverSocket != null && !serverSocket.isClosed()) {
                        System.err.println("❌ Error accepting client connection: " + e.getMessage());
                    }
                    break;
                }
            }
        } catch (IOException e) {
            if (isRunning) {
                System.err.println("❌ Socket server error: " + e.getMessage());
            }
        } finally {
            isRunning = false;
            System.out.println("🛑 Master TCP Socket Server stopped");
        }
    }

    private void handleTcpClient(Socket clientSocket) {
        if (!isRunning) return;
        
        activeConnections.incrementAndGet();
        try (BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
             PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true)) {
            
            System.out.println("🔗 New TCP client connected: " + clientSocket.getRemoteSocketAddress() + 
                             " (Active connections: " + activeConnections.get() + ")");
            
            String inputLine;
            while (isRunning && (inputLine = in.readLine()) != null) {
                try {
                    Map<String, Object> request = objectMapper.readValue(inputLine, Map.class);
                    Map<String, Object> response = processSocketRequest(request);
                    out.println(objectMapper.writeValueAsString(response));
                    
                    // Log the operation
                    String operation = (String) request.get("operation");
                    String key = (String) request.get("key");
                    System.out.println("📡 Socket operation: " + operation + 
                                     (key != null ? " for key: " + key : ""));
                } catch (Exception e) {
                    Map<String, Object> errorResponse = new HashMap<>();
                    errorResponse.put("status", "error");
                    errorResponse.put("message", "Invalid request format: " + e.getMessage());
                    errorResponse.put("timestamp", System.currentTimeMillis());
                    out.println(objectMapper.writeValueAsString(errorResponse));
                }
            }
        } catch (Exception e) {
            if (isRunning) {
                System.err.println("❌ Error handling TCP client: " + e.getMessage());
            }
        } finally {
            activeConnections.decrementAndGet();
            try {
                if (clientSocket != null && !clientSocket.isClosed()) {
                    clientSocket.close();
                }
                System.out.println("🔌 TCP client disconnected (Active connections: " + activeConnections.get() + ")");
            } catch (IOException e) {
                System.err.println("Error closing client socket: " + e.getMessage());
            }
        }
    }

    private Map<String, Object> processSocketRequest(Map<String, Object> request) {
        Map<String, Object> response = new HashMap<>();
        String operation = (String) request.get("operation");
        
        if (operation == null) {
            response.put("status", "error");
            response.put("message", "Operation is required");
            response.put("available_operations", Arrays.asList("GET", "SET", "HEALTH", "PING", "STATS"));
            return response;
        }
        
        try {
            switch (operation.toUpperCase()) {
                case "GET":
                    String getKey = (String) request.get("key");
                    if (getKey == null) {
                        response.put("status", "error");
                        response.put("message", "Key is required for GET operation");
                        return response;
                    }
                    String getValue = masterService.getKey(getKey).get();
                    response.put("status", "success");
                    response.put("value", getValue);
                    response.put("operation", "GET");
                    response.put("key", getKey);
                    response.put("timestamp", System.currentTimeMillis());
                    break;
                    
                case "SET":
                    String setKey = (String) request.get("key");
                    String setValue = (String) request.get("value");
                    if (setKey == null) {
                        response.put("status", "error");
                        response.put("message", "Key is required for SET operation");
                        return response;
                    }
                    if (setValue == null) setValue = "";
                    
                    String setResult = masterService.setKey(setKey, setValue).get();
                    response.put("status", "success");
                    response.put("message", setResult);
                    response.put("operation", "SET");
                    response.put("key", setKey);
                    response.put("value", setValue);
                    response.put("timestamp", System.currentTimeMillis());
                    break;
                    
                case "HEALTH":
                    Set<String> slaves = masterService.getSlaves();
                    Map<String, Object> healthDetails = new HashMap<>();
                    healthDetails.put("master_status", "healthy");
                    healthDetails.put("slaves_count", slaves.size());
                    healthDetails.put("active_connections", activeConnections.get());
                    healthDetails.put("uptime", System.currentTimeMillis() - startTime);
                    
                    response.put("status", "success");
                    response.put("message", "Master node is healthy");
                    response.put("health_details", healthDetails);
                    response.put("operation", "HEALTH");
                    response.put("timestamp", System.currentTimeMillis());
                    break;
                    
                case "PING":
                    response.put("status", "success");
                    response.put("message", "pong");
                    response.put("operation", "PING");
                    response.put("timestamp", System.currentTimeMillis());
                    break;
                    
                case "STATS":
                    Map<String, Object> stats = new HashMap<>();
                    stats.put("total_slaves", masterService.getSlaves().size());
                    stats.put("socket_connections", activeConnections.get());
                    stats.put("uptime", System.currentTimeMillis() - startTime);
                    
                    response.put("status", "success");
                    response.put("stats", stats);
                    response.put("operation", "STATS");
                    response.put("timestamp", System.currentTimeMillis());
                    break;
                    
                default:
                    response.put("status", "error");
                    response.put("message", "Unknown operation: " + operation);
                    response.put("available_operations", Arrays.asList("GET", "SET", "HEALTH", "PING", "STATS"));
                    response.put("timestamp", System.currentTimeMillis());
            }
        } catch (Exception e) {
            response.put("status", "error");
            response.put("message", e.getMessage());
            response.put("operation", operation);
            response.put("timestamp", System.currentTimeMillis());
            System.err.println("Error processing socket request: " + e.getMessage());
        }
        
        return response;
    }

    public void stopServer() {
        isRunning = false;
        try {
            if (serverSocket != null && !serverSocket.isClosed()) {
                serverSocket.close();
                System.out.println("🛑 TCP Socket Server stopped");
            }
            if (executorService != null && !executorService.isShutdown()) {
                executorService.shutdown();
            }
        } catch (IOException e) {
            System.err.println("Error stopping socket server: " + e.getMessage());
        }
    }
}

// import com.fasterxml.jackson.databind.ObjectMapper;
// import org.springframework.beans.factory.annotation.Autowired;
// import org.springframework.boot.CommandLineRunner;
// import org.springframework.stereotype.Component;

// import java.io.*;
// import java.net.ServerSocket;
// import java.net.Socket;
// import java.util.Arrays;
// import java.util.HashMap;
// import java.util.Map;
// import java.util.Set;
// import java.util.concurrent.ExecutorService;
// import java.util.concurrent.Executors;
// import java.util.concurrent.atomic.AtomicInteger;

// @Component
// public class MasterSocketHandler implements CommandLineRunner {

//     @Autowired
//     private MasterService masterService;
    
//     private final ExecutorService executorService = Executors.newFixedThreadPool(50);
//     private final ObjectMapper objectMapper = new ObjectMapper();
//     private ServerSocket serverSocket;
//     private final long startTime = System.currentTimeMillis();
//     private final AtomicInteger activeConnections = new AtomicInteger(0);

//     @Override
//     public void run(String... args) throws Exception {
//         // Start socket server in a separate thread to avoid blocking Spring Boot startup
//         new Thread(this::startSocketServer).start();
//     }

//     private void startSocketServer() {
//         try {
//             serverSocket = new ServerSocket(8888);
//             System.out.println("🚀 Master TCP Socket Server started on port 8888");
            
//             while (!serverSocket.isClosed()) {
//                 Socket clientSocket = serverSocket.accept();
//                 executorService.submit(() -> handleTcpClient(clientSocket));
//             }
//         } catch (IOException e) {
//             if (!serverSocket.isClosed()) {
//                 System.err.println("❌ Socket server error: " + e.getMessage());
//             }
//         }
//     }

//     private void handleTcpClient(Socket clientSocket) {
//         activeConnections.incrementAndGet();
//         try (BufferedReader in = new BufferedReader(new InputStreamReader(clientSocket.getInputStream()));
//              PrintWriter out = new PrintWriter(clientSocket.getOutputStream(), true)) {
            
//             System.out.println("🔗 New TCP client connected: " + clientSocket.getRemoteSocketAddress() + 
//                              " (Active connections: " + activeConnections.get() + ")");
            
//             String inputLine;
//             while ((inputLine = in.readLine()) != null) {
//                 try {
//                     Map<String, Object> request = objectMapper.readValue(inputLine, Map.class);
//                     Map<String, Object> response = processSocketRequest(request);
//                     out.println(objectMapper.writeValueAsString(response));
                    
//                     // Log the operation
//                     String operation = (String) request.get("operation");
//                     String key = (String) request.get("key");
//                     System.out.println("📡 Socket operation: " + operation + 
//                                      (key != null ? " for key: " + key : ""));
//                 } catch (Exception e) {
//                     Map<String, Object> errorResponse = new HashMap<>();
//                     errorResponse.put("status", "error");
//                     errorResponse.put("message", "Invalid request format: " + e.getMessage());
//                     errorResponse.put("timestamp", System.currentTimeMillis());
//                     out.println(objectMapper.writeValueAsString(errorResponse));
//                 }
//             }
//         } catch (Exception e) {
//             System.err.println("❌ Error handling TCP client: " + e.getMessage());
//         } finally {
//             activeConnections.decrementAndGet();
//             try {
//                 clientSocket.close();
//                 System.out.println("🔌 TCP client disconnected (Active connections: " + activeConnections.get() + ")");
//             } catch (IOException e) {
//                 System.err.println("Error closing client socket: " + e.getMessage());
//             }
//         }
//     }

//     private Map<String, Object> processSocketRequest(Map<String, Object> request) {
//         Map<String, Object> response = new HashMap<>();
//         String operation = (String) request.get("operation");
        
//         try {
//             switch (operation.toUpperCase()) {
//                 case "GET":
//                     String getKey = (String) request.get("key");
//                     String getValue = masterService.getKey(getKey).get();
//                     response.put("status", "success");
//                     response.put("value", getValue);
//                     response.put("operation", "GET");
//                     response.put("key", getKey);
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "SET":
//                     String setKey = (String) request.get("key");
//                     String setValue = (String) request.get("value");
//                     String setResult = masterService.setKey(setKey, setValue).get();
//                     response.put("status", "success");
//                     response.put("message", setResult);
//                     response.put("operation", "SET");
//                     response.put("key", setKey);
//                     response.put("value", setValue);
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "GET_SLAVES":
//                     response.put("status", "success");
//                     response.put("slaves", masterService.getSlaves());
//                     response.put("operation", "GET_SLAVES");
//                     response.put("slaves_count", masterService.getSlaves().size());
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "HEALTH":
//                     Set<String> slaves = masterService.getSlaves();
//                     Map<String, Object> healthDetails = new HashMap<>();
//                     healthDetails.put("master_status", "healthy");
//                     healthDetails.put("slaves_count", slaves.size());
//                     healthDetails.put("active_connections", activeConnections.get());
//                     healthDetails.put("uptime", System.currentTimeMillis() - startTime);
                    
//                     // Check individual slave health
//                     Map<String, String> slaveHealth = new HashMap<>();
//                     for (String slaveId : slaves) {
//                         try {
//                             Map<String, Object> slaveData = masterService.getSlaveData(slaveId);
//                             slaveHealth.put(slaveId, slaveData.isEmpty() ? "unreachable" : "healthy");
//                         } catch (Exception e) {
//                             slaveHealth.put(slaveId, "error");
//                         }
//                     }
//                     healthDetails.put("slave_health", slaveHealth);
                    
//                     response.put("status", "success");
//                     response.put("message", "Master node is healthy");
//                     response.put("health_details", healthDetails);
//                     response.put("operation", "HEALTH");
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "PING":
//                     response.put("status", "success");
//                     response.put("message", "pong");
//                     response.put("operation", "PING");
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "STATS":
//                     Map<String, Object> stats = new HashMap<>();
//                     stats.put("total_slaves", masterService.getSlaves().size());
//                     stats.put("total_keys", getTotalKeys());
//                     stats.put("socket_connections", getActiveConnections());
//                     stats.put("system_memory", getMemoryInfo());
                    
//                     response.put("status", "success");
//                     response.put("stats", stats);
//                     response.put("operation", "STATS");
//                     response.put("timestamp", System.currentTimeMillis());
//                     break;
                    
//                 case "SHUTDOWN":
//                     response.put("status", "success");
//                     response.put("message", "Shutdown initiated");
//                     response.put("operation", "SHUTDOWN");
//                     response.put("timestamp", System.currentTimeMillis());
//                     // Graceful shutdown
//                     new Thread(() -> {
//                         try {
//                             Thread.sleep(2000);
//                             stopServer();
//                         } catch (InterruptedException e) {
//                             Thread.currentThread().interrupt();
//                         }
//                     }).start();
//                     break;
                    
//                 default:
//                     response.put("status", "error");
//                     response.put("message", "Unknown operation: " + operation);
//                     response.put("available_operations", Arrays.asList("GET", "SET", "GET_SLAVES", "HEALTH", "PING", "STATS", "SHUTDOWN"));
//                     response.put("timestamp", System.currentTimeMillis());
//             }
//         } catch (Exception e) {
//             response.put("status", "error");
//             response.put("message", e.getMessage());
//             response.put("operation", operation);
//             response.put("timestamp", System.currentTimeMillis());
//             System.err.println("Error processing socket request: " + e.getMessage());
//         }
        
//         return response;
//     }

//     private int getTotalKeys() {
//         return masterService.getSlaves().stream()
//             .mapToInt(slaveId -> {
//                 try {
//                     Map<String, Object> data = masterService.getSlaveData(slaveId);
//                     return data.size();
//                 } catch (Exception e) {
//                     return 0;
//                 }
//             })
//             .sum();
//     }

//     private int getActiveConnections() {
//         return activeConnections.get();
//     }

//     private Map<String, Object> getMemoryInfo() {
//         Runtime runtime = Runtime.getRuntime();
//         Map<String, Object> memInfo = new HashMap<>();
//         memInfo.put("total", runtime.totalMemory());
//         memInfo.put("free", runtime.freeMemory());
//         memInfo.put("used", runtime.totalMemory() - runtime.freeMemory());
//         memInfo.put("max", runtime.maxMemory());
//         return memInfo;
//     }

//     public void stopServer() {
//         try {
//             if (serverSocket != null && !serverSocket.isClosed()) {
//                 serverSocket.close();
//                 System.out.println("🛑 TCP Socket Server stopped");
//             }
//             executorService.shutdown();
//         } catch (IOException e) {
//             System.err.println("Error stopping socket server: " + e.getMessage());
//         }
//     }
// }