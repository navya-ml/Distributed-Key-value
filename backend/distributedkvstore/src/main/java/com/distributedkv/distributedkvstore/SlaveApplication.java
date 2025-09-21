package com.distributedkv.distributedkvstore;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;

@SpringBootApplication
@EnableAsync
public class SlaveApplication {
    public static void main(String[] args) {
        // Allow setting port via command line arguments
        if (args.length > 0) {
            System.setProperty("server.port", args[0]);
        }
        SpringApplication.run(SlaveApplication.class, args);
    }

    @Bean(name = "slaveTaskExecutor")
    public Executor taskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(5);
        executor.setMaxPoolSize(10);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("Slave-");
        executor.initialize();
        return executor;
    }
}
