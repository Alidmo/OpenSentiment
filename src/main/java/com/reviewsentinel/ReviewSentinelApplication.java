package com.reviewsentinel;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * ReviewSentinel – entry point.
 *
 * Virtual threads are activated via application.yml:
 *   spring.threads.virtual.enabled=true
 *
 * This tells Spring Boot to use a VirtualThreadTaskExecutor for all
 * @Async tasks, servlet threads, and Kafka listener threads — so blocking
 * LLM calls park the virtual thread cheaply instead of monopolizing a
 * platform thread from a bounded pool.
 */
@SpringBootApplication
public class ReviewSentinelApplication {

    public static void main(String[] args) {
        SpringApplication.run(ReviewSentinelApplication.class, args);
    }
}
