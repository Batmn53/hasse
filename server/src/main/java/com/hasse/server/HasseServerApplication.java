package com.hasse.server;

import com.hasse.server.config.HasseProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(HasseProperties.class)
public class HasseServerApplication {

    public static void main(String[] args) {
        SpringApplication.run(HasseServerApplication.class, args);
    }
}
