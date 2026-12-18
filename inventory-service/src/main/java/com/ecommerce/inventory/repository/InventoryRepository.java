package com.ecommerce.inventory.repository;

import com.ecommerce.inventory.entity.InventoryEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;

public interface InventoryRepository extends JpaRepository<InventoryEntity, Long> {

    Optional<InventoryEntity> findByProductId(String productId);

    /**
     * Atomic conditional stock deduction at the database level.
     *
     * Why conditional UPDATE instead of read -> check -> save in Java?
     * Under concurrent consumers or simultaneous orders, read-then-write causes lost updates
     * or negative stock. A single SQL UPDATE with "AND i.quantity >= :quantity" lets MySQL
     * row-locking guarantee stock never goes below 0.
     *
     * @return number of rows updated (1 if stock reduced, 0 if product missing or insufficient stock)
     */
    @Modifying
    @Query("""
            UPDATE InventoryEntity i
               SET i.quantity = i.quantity - :quantity,
                   i.updatedAt = :updatedAt
             WHERE i.productId = :productId
               AND i.quantity >= :quantity
            """)
    int reduceStock(
            @Param("productId") String productId,
            @Param("quantity") int quantity,
            @Param("updatedAt") Instant updatedAt);

    /**
     * Saga Compensation: Releases previously reserved stock when an order is cancelled.
     */
    @Modifying
    @Query("""
            UPDATE InventoryEntity i
               SET i.quantity = i.quantity + :quantity,
                   i.updatedAt = :updatedAt
             WHERE i.productId = :productId
            """)
    int releaseStock(
            @Param("productId") String productId,
            @Param("quantity") int quantity,
            @Param("updatedAt") Instant updatedAt);
}
