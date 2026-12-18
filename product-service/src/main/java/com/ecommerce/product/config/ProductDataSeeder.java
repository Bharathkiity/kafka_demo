package com.ecommerce.product.config;

import com.ecommerce.product.entity.ProductEntity;
import com.ecommerce.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;

@Component
@RequiredArgsConstructor
public class ProductDataSeeder implements CommandLineRunner {

    private final ProductRepository productRepository;

    @Override
    public void run(String... args) {
        seed("LAPTOP-101", "Pro Gaming Laptop 16\"", "16-inch OLED workstation laptop", "Laptops", new BigDecimal("1000.00"));
        seed("MOUSE-202", "Wireless Ergonomic Mouse", "Silent multi-device wireless mouse", "Accessories", new BigDecimal("25.00"));
        seed("KEYBOARD-303", "Mechanical Keyboard RGB", "Hot-swappable mechanical keyboard", "Accessories", new BigDecimal("80.00"));
        seed("MONITOR-404", "4K UltraSharp Monitor 27\"", "IPS 4K developer display", "Monitors", new BigDecimal("450.00"));
        seed("HEADSET-505", "Noise Cancelling Headset", "ANC wireless studio headset", "Audio", new BigDecimal("150.00"));
    }

    private void seed(String productId, String name, String desc, String category, BigDecimal price) {
        if (productRepository.findByProductIdAndActiveTrue(productId).isEmpty()) {
            productRepository.save(ProductEntity.builder()
                    .productId(productId)
                    .name(name)
                    .description(desc)
                    .category(category)
                    .price(price)
                    .active(true)
                    .updatedAt(Instant.now())
                    .build());
        }
    }
}
