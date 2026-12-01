package com.clickstream.api;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entrypoint for the Clickstream Event Ingestion and Online Feature Serving API.
 */
@SpringBootApplication
@EnableScheduling
public class ClickstreamApiApplication {

    public static void main(String[] args) {
        SpringApplication.run(ClickstreamApiApplication.class, args);
    }
}
