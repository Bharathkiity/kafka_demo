package com.ecommerce.inventory.controller;

import com.ecommerce.inventory.dto.ProductCatalogDto;
import com.ecommerce.inventory.entity.FailedEventEntity;
import com.ecommerce.inventory.entity.InventoryEntity;
import com.ecommerce.inventory.entity.ProcessedEventEntity;
import com.ecommerce.inventory.service.InventoryService;
import com.ecommerce.inventory.service.ProductCatalogService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping({"/api/v1/inventory", "/api/inventory"})
@RequiredArgsConstructor
public class InventoryController {

    private final InventoryService inventoryService;
    private final ProductCatalogService catalogService;

    @GetMapping
    public ResponseEntity<List<InventoryEntity>> getAllInventory() {
        return ResponseEntity.ok(inventoryService.getAllInventory());
    }

    @GetMapping("/{productId}")
    public ResponseEntity<?> getByProductId(@PathVariable String productId) {
        try {
            return ResponseEntity.ok(inventoryService.getInventoryByProductId(productId));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        }
    }

    /**
     * Stage D: Redis Cache-Aside read endpoint.
     * Call twice in Postman and watch inventory-service logs:
     * - 1st call: "REDIS CACHE MISS -> Querying MySQL"
     * - 2nd call: 0 SQL queries (served straight from Redis!)
     */
    @GetMapping("/catalog/{productId}")
    public ResponseEntity<?> getCatalogProduct(@PathVariable String productId) {
        try {
            long startNs = System.nanoTime();
            ProductCatalogDto product = catalogService.getProductById(productId);
            long elapsedMs = (System.nanoTime() - startNs) / 1_000_000;
            return ResponseEntity.ok(Map.of(
                    "lookupTimeMs", elapsedMs,
                    "product", product
            ));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        }
    }

    @PutMapping("/catalog/{productId}/price")
    public ResponseEntity<?> updateCatalogPrice(
            @PathVariable String productId,
            @RequestParam BigDecimal price) {
        try {
            return ResponseEntity.ok(catalogService.updateProductPrice(productId, price));
        } catch (NoSuchElementException ex) {
            return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
        }
    }

    @GetMapping("/processed-events")
    public ResponseEntity<List<ProcessedEventEntity>> getProcessedEvents() {
        return ResponseEntity.ok(inventoryService.getProcessedEvents());
    }

    @GetMapping("/failed-events")
    public ResponseEntity<List<FailedEventEntity>> getFailedEvents() {
        return ResponseEntity.ok(inventoryService.getFailedEvents());
    }

    @PostMapping("/reset")
    public ResponseEntity<List<InventoryEntity>> resetStock() {
        return ResponseEntity.ok(inventoryService.resetDefaultStock());
    }
}
