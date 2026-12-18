package com.ecommerce.inventory;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;

/**
 * Entry point for Inventory Service (Port 8182).
 * Responsibilities:
 * 1. Saga Participant: Reserves stock on inventory-commands and publishes inventory-events.
 * 2. Non-Blocking Retry Topics (@RetryableTopic -> -retry-0/1/2 -> -dlt).
 * 3. Redis Cache-Aside (@EnableCaching) for Product Catalog lookups.
 */
@SpringBootApplication
@EnableCaching
public class InventoryServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(InventoryServiceApplication.class, args);
    }
}
