package com.distributedkv.distributedkvstore;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
@SpringBootApplication
@EnableAsync
public class DistributedkvstoreApplication {

	public static void main(String[] args) {
		boolean isMaster = true;
        String nodeType = "master";
        
        for (String arg : args) {
            if (arg.contains("slave") || arg.contains("5001") || arg.contains("5002") || arg.contains("5003")) {
                isMaster = false;
                nodeType = "slave";
                break;
            }
        }
        
        System.setProperty("app.node.type", nodeType);
        
        if (isMaster) {
            System.out.println("🚀 Starting MASTER node...");
        } else {
            System.out.println("🚀 Starting SLAVE node...");
        }
        
        SpringApplication.run(DistributedkvstoreApplication.class, args);
        
        if (isMaster) {
            System.out.println("✅ Master node started successfully!");
            System.out.println("🔗 API available at: http://localhost:8080/api/master/");
            System.out.println("🔌 TCP Socket server on port: 8888");
        } else {
            System.out.println("✅ Slave node started successfully!");
        }
	}
 @Bean(name = "taskExecutor")
    public Executor taskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10);
        executor.setMaxPoolSize(20);
        executor.setQueueCapacity(500);
        executor.setThreadNamePrefix("DistributedKV-");
        executor.initialize();
        return executor;
    }
}
