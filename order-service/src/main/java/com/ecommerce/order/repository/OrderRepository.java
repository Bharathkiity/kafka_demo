package com.ecommerce.order.repository;

import com.ecommerce.order.dto.OrderSummaryProjection;
import com.ecommerce.order.entity.OrderEntity;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;

public interface OrderRepository extends JpaRepository<OrderEntity, Long> {

    Optional<OrderEntity> findByOrderId(String orderId);

    Optional<OrderEntity> findByIdempotencyKey(String idempotencyKey);

    Page<OrderEntity> findByUserId(String userId, Pageable pageable);

    Page<OrderEntity> findByStatus(String status, Pageable pageable);

    /**
     * Optimized query solving the N+1 problem: fetches all orders AND their items in 1 SQL JOIN!
     */
    @Query("SELECT DISTINCT o FROM OrderEntity o LEFT JOIN FETCH o.items")
    List<OrderEntity> findAllWithItems();

    /**
     * Solution 2: Named JPA @EntityGraph (FETCH plan keeps entity mapping LAZY everywhere else).
     */
    @EntityGraph(value = "Order.withItems", type = EntityGraph.EntityGraphType.FETCH)
    @Query("SELECT o FROM OrderEntity o")
    List<OrderEntity> findAllWithEntityGraph();

    /**
     * Solution 3: Direct DTO constructor projection (1 SQL query, zero entity proxies loaded).
     */
    @Query("""
            SELECT new com.ecommerce.order.dto.OrderSummaryProjection(
                o.orderId, o.status, o.amount, COUNT(i.id)
            )
            FROM OrderEntity o
            LEFT JOIN o.items i
            GROUP BY o.id, o.orderId, o.status, o.amount
            """)
    List<OrderSummaryProjection> findOrderSummaryDtos();

    /**
     * Solution 4 (Paginated 2-Step): Step 1 fetches only 1 page of parent IDs with real SQL LIMIT.
     */
    @Query("SELECT o.id FROM OrderEntity o")
    Page<Long> findOrderIdsPage(Pageable pageable);

    /**
     * Solution 4 (Paginated 2-Step): Step 2 fetches full entities + items ONLY for that page's IDs.
     */
    @Query("SELECT DISTINCT o FROM OrderEntity o LEFT JOIN FETCH o.items WHERE o.id IN :ids ORDER BY o.createdAt DESC")
    List<OrderEntity> findByIdInWithItems(@Param("ids") List<Long> ids);

    @Modifying
    @Query("""
            UPDATE OrderEntity o
               SET o.publishStatus = :publishStatus,
                   o.kafkaTopic = :topic,
                   o.kafkaPartition = :partition,
                   o.kafkaOffset = :offset
             WHERE o.orderId = :orderId
            """)
    int updateKafkaPublishResult(
            @Param("orderId") String orderId,
            @Param("publishStatus") String publishStatus,
            @Param("topic") String topic,
            @Param("partition") Integer partition,
            @Param("offset") Long offset
    );
}
