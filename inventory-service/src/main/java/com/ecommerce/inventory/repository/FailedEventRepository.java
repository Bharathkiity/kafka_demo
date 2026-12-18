package com.ecommerce.inventory.repository;

import com.ecommerce.inventory.entity.FailedEventEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface FailedEventRepository extends JpaRepository<FailedEventEntity, Long> {
}
