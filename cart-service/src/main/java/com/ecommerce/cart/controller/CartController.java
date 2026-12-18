package com.ecommerce.cart.controller;

import com.ecommerce.cart.dto.CartDtos;
import com.ecommerce.cart.service.CartService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/v1/cart")
@RequiredArgsConstructor
public class CartController {

    private final CartService cartService;

    @GetMapping
    public ResponseEntity<CartDtos.CartSummaryResponse> getCart(
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId) {
        return ResponseEntity.ok(cartService.getCart(userId));
    }

    @PostMapping("/items")
    public ResponseEntity<CartDtos.CartSummaryResponse> addItem(
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId,
            @Valid @RequestBody CartDtos.AddCartItemRequest request) {
        return ResponseEntity.ok(cartService.addItem(userId, request));
    }

    @PatchMapping("/items/{productId}")
    public ResponseEntity<CartDtos.CartSummaryResponse> updateQuantity(
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId,
            @PathVariable String productId,
            @Valid @RequestBody CartDtos.UpdateQuantityRequest request) {
        return ResponseEntity.ok(cartService.updateQuantity(userId, productId, request.quantity()));
    }

    @DeleteMapping("/items/{productId}")
    public ResponseEntity<CartDtos.CartSummaryResponse> removeItem(
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId,
            @PathVariable String productId) {
        return ResponseEntity.ok(cartService.removeItem(userId, productId));
    }

    @DeleteMapping
    public ResponseEntity<Void> clearCart(
            @RequestHeader(value = "X-User-Id", defaultValue = "guest") String userId) {
        cartService.clearCart(userId);
        return ResponseEntity.noContent().build();
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<Map<String, String>> handleNotFound(NoSuchElementException ex) {
        return ResponseEntity.status(404).body(Map.of("error", ex.getMessage()));
    }
}
