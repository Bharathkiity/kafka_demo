package com.ecommerce.notification.controller;

import com.ecommerce.notification.entity.NotificationLogEntity;
import com.ecommerce.notification.service.NotificationService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping({"/api/v1/notifications", "/api/notifications"})
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationService notificationService;

    @GetMapping
    public ResponseEntity<List<NotificationLogEntity>> getNotifications() {
        return ResponseEntity.ok(notificationService.getAllNotifications());
    }

    @PostMapping("/test")
    public ResponseEntity<NotificationLogEntity> sendTestNotification(
            @RequestParam(required = false) String orderId,
            @RequestParam(required = false) String message) {
        return ResponseEntity.ok(notificationService.sendTestNotification(orderId, message));
    }
}
