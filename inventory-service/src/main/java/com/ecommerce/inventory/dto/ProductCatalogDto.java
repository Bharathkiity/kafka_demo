package com.ecommerce.inventory.dto;

import com.ecommerce.inventory.entity.InventoryEntity;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;

/**
 * Product catalog DTO cached in Redis (TTL 60s).
 * Standard non-final class for clean Jackson JSON serialization/deserialization.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ProductCatalogDto implements Serializable {

    private String productId;
    private String productName;
    private BigDecimal price;
    private int availableQuantity;
    private Instant updatedAt;

    public static ProductCatalogDto from(InventoryEntity entity) {
        return ProductCatalogDto.builder()
                .productId(entity.getProductId())
                .productName(entity.getProductName())
                .price(entity.getPrice())
                .availableQuantity(entity.getQuantity())
                .updatedAt(entity.getUpdatedAt())
                .build();
    }
}
