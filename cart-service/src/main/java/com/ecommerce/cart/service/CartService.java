package com.ecommerce.cart.service;

import com.ecommerce.cart.dto.CartDtos;
import com.ecommerce.cart.entity.CartItemEntity;
import com.ecommerce.cart.repository.CartItemRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;

@Service
@RequiredArgsConstructor
@Slf4j
public class CartService {

    private final CartItemRepository cartItemRepository;

    @Transactional(readOnly = true)
    public CartDtos.CartSummaryResponse getCart(String userId) {
        List<CartDtos.CartItemView> items = cartItemRepository.findByUserId(userId).stream()
                .map(i -> new CartDtos.CartItemView(
                        i.getProductId(),
                        i.getQuantity(),
                        i.getUnitPrice(),
                        i.getUnitPrice().multiply(BigDecimal.valueOf(i.getQuantity()))
                ))
                .toList();
        BigDecimal grandTotal = items.stream()
                .map(CartDtos.CartItemView::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
        return new CartDtos.CartSummaryResponse(userId, items, grandTotal);
    }

    @Transactional
    public CartDtos.CartSummaryResponse addItem(String userId, CartDtos.AddCartItemRequest request) {
        CartItemEntity item = cartItemRepository.findByUserIdAndProductId(userId, request.productId())
                .map(existing -> {
                    existing.setQuantity(existing.getQuantity() + request.quantity());
                    existing.setUnitPrice(request.unitPrice());
                    existing.setUpdatedAt(Instant.now());
                    return existing;
                })
                .orElseGet(() -> CartItemEntity.builder()
                        .userId(userId)
                        .productId(request.productId())
                        .quantity(request.quantity())
                        .unitPrice(request.unitPrice())
                        .updatedAt(Instant.now())
                        .build());
        cartItemRepository.save(item);
        return getCart(userId);
    }

    @Transactional
    public CartDtos.CartSummaryResponse updateQuantity(String userId, String productId, int quantity) {
        CartItemEntity item = cartItemRepository.findByUserIdAndProductId(userId, productId)
                .orElseThrow(() -> new NoSuchElementException("Cart item not found: " + productId));
        item.setQuantity(quantity);
        item.setUpdatedAt(Instant.now());
        cartItemRepository.save(item);
        return getCart(userId);
    }

    @Transactional
    public CartDtos.CartSummaryResponse removeItem(String userId, String productId) {
        cartItemRepository.deleteByUserIdAndProductId(userId, productId);
        return getCart(userId);
    }

    @Transactional
    public void clearCart(String userId) {
        cartItemRepository.deleteByUserId(userId);
        log.info("Cleared cart for userId={}", userId);
    }
}
