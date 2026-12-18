package com.ecommerce.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Entry point for Order Service (Port 8181).
 * Responsibilities:
 * 1. Transactional Outbox Pattern (@EnableScheduling runs OutboxRelayScheduler).
 * 2. Saga Orchestrator (coordinates Order -> Payment -> Inventory & Compensation).
 * 3. N+1 Query vs JOIN FETCH optimization demonstration.
 */
@SpringBootApplication
@EnableScheduling
public class OrderServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(OrderServiceApplication.class, args);
    }
}
