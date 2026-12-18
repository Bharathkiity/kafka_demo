package com.ecommerce.notification.repository;

import com.ecommerce.notification.entity.NotificationLogEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface NotificationLogRepository extends JpaRepository<NotificationLogEntity, Long> {

    boolean existsByEventId(String eventId);
}
