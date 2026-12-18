package com.ecommerce.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for Notification Service (Port 8183).
 * Role in Kafka architecture: SECOND INDEPENDENT CONSUMER GROUP ("notification-group").
 * Consumes the exact same "order-events" stream independently from Inventory Service.
 */
@SpringBootApplication
public class NotificationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationServiceApplication.class, args);
    }
}
