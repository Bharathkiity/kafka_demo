package com.ecommerce.inventory.config;

import com.ecommerce.inventory.entity.InventoryEntity;
import com.ecommerce.inventory.repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Ensures default catalog products exist in inventory_db on startup.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryDataSeeder implements CommandLineRunner {

    private final InventoryRepository inventoryRepository;

    @Override
    public void run(String... args) {
        seedIfAbsent("LAPTOP-101", "Pro Gaming Laptop 16\"", new BigDecimal("1000.00"), 100);
        seedIfAbsent("MOUSE-202", "Wireless Ergonomic Mouse", new BigDecimal("25.00"), 50);
        seedIfAbsent("KEYBOARD-303", "Mechanical Keyboard RGB", new BigDecimal("80.00"), 30);
        seedIfAbsent("MONITOR-404", "4K UltraSharp Monitor 27\"", new BigDecimal("450.00"), 20);
        seedIfAbsent("HEADSET-505", "Noise Cancelling Headset", new BigDecimal("150.00"), 40);
    }

    private void seedIfAbsent(String productId, String productName, BigDecimal price, int initialQuantity) {
        if (inventoryRepository.findByProductId(productId).isEmpty()) {
            inventoryRepository.save(InventoryEntity.builder()
                    .productId(productId)
                    .productName(productName)
                    .price(price)
                    .quantity(initialQuantity)
                    .updatedAt(Instant.now())
                    .build());
            log.info("Seeded product inventory: {} ({}) price={} qty={}",
                    productId, productName, price, initialQuantity);
        }
    }
}
