// package com.distributedkv.distributedkvstore.controller;
// import com.distributedkv.distributedkvstore.service.MasterService;
// import org.springframework.beans.factory.annotation.Autowired;
// import org.springframework.http.ResponseEntity;
// import org.springframework.web.bind.annotation.*;

// import java.util.Map;
// import java.util.Set;
// import java.util.concurrent.CompletableFuture;

// @RestController
// @RequestMapping("/api/master")
// @CrossOrigin(origins = "*")
// public class MasterController {

//     @Autowired
//     private MasterService masterService;

//     @GetMapping("/getKey")
//     public CompletableFuture<ResponseEntity<String>> getKey(@RequestParam String key) {
//         return masterService.getKey(key)
//             .thenApply(result -> ResponseEntity.ok(result));
//     }

//     @PostMapping("/setKey")
//     public CompletableFuture<ResponseEntity<String>> setKey(@RequestParam String key, @RequestParam String value) {
//         return masterService.setKey(key, value)
//             .thenApply(result -> ResponseEntity.ok(result));
//     }

//     @PostMapping("/addSlave")
//     public ResponseEntity<String> addSlave(@RequestParam String slaveId, @RequestParam String slaveUrl) {
//         masterService.addSlave(slaveId, slaveUrl);
//         return ResponseEntity.ok("Slave added successfully: " + slaveId);
//     }

//     @DeleteMapping("/removeSlave")
//     public ResponseEntity<String> removeSlave(@RequestParam String slaveId) {
//         masterService.removeSlave(slaveId);
//         return ResponseEntity.ok("Slave removed successfully: " + slaveId);
//     }

//     @GetMapping("/slaves")
//     public ResponseEntity<Set<String>> getSlaves() {
//         return ResponseEntity.ok(masterService.getSlaves());
//     }

//     @GetMapping("/slave-data")
//     public ResponseEntity<Map<String, Object>> getSlaveData(@RequestParam String slaveId) {
//         return ResponseEntity.ok(masterService.getSlaveData(slaveId));
//     }

//     @GetMapping("/health")
//     public ResponseEntity<String> health() {
//         return ResponseEntity.ok("Master node is healthy");
//     }
// }
