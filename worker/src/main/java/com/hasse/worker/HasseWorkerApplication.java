package com.hasse.worker;

import com.hasse.worker.config.WorkerProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(WorkerProperties.class)
public class HasseWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(HasseWorkerApplication.class, args);
    }
}
