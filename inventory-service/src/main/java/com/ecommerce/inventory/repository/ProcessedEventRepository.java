package com.ecommerce.inventory.repository;

import com.ecommerce.inventory.entity.ProcessedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEventEntity, String> {

    boolean existsByOrderIdAndAction(String orderId, String action);
}
