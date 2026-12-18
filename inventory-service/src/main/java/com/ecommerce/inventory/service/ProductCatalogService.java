package com.ecommerce.inventory.service;

import com.ecommerce.inventory.dto.ProductCatalogDto;
import com.ecommerce.inventory.entity.InventoryEntity;
import com.ecommerce.inventory.repository.InventoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.NoSuchElementException;

/**
 * Stage D: Cache-Aside Pattern using Redis (@Cacheable, @CachePut, @CacheEvict).
 *
 * - First GET /api/inventory/catalog/LAPTOP-101 -> logs CACHE MISS and queries MySQL.
 * - Subsequent calls within 60s TTL -> served straight from Redis (0 SQL queries!).
 * - Updating price (@CachePut) or reducing stock (@CacheEvict) prevents stale cache data.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProductCatalogService {

    private final InventoryRepository inventoryRepository;

    @Cacheable(value = "products", key = "#productId")
    @Transactional(readOnly = true)
    public ProductCatalogDto getProductById(String productId) {
        log.info("REDIS CACHE MISS -> Querying MySQL inventory_db for productId={}", productId);
        InventoryEntity entity = inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
        return ProductCatalogDto.from(entity);
    }

    @CachePut(value = "products", key = "#productId")
    @Transactional
    public ProductCatalogDto updateProductPrice(String productId, BigDecimal newPrice) {
        InventoryEntity entity = inventoryRepository.findByProductId(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
        entity.setPrice(newPrice);
        entity.setUpdatedAt(Instant.now());
        InventoryEntity saved = inventoryRepository.save(entity);
        log.info("Updated price in MySQL & refreshed Redis cache (@CachePut) for productId={}, price={}",
                productId, newPrice);
        return ProductCatalogDto.from(saved);
    }

    @CacheEvict(value = "products", key = "#productId")
    public void evictProductCache(String productId) {
        log.debug("Evicted Redis cache (@CacheEvict) for productId={}", productId);
    }
}
