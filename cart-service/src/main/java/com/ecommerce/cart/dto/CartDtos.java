package com.ecommerce.cart.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.util.List;

public final class CartDtos {

    private CartDtos() {
    }

    public record AddCartItemRequest(
            @NotBlank String productId,
            @Min(1) int quantity,
            @NotNull @DecimalMin("0.01") BigDecimal unitPrice
    ) {
    }

    public record UpdateQuantityRequest(@Min(1) int quantity) {
    }

    public record CartItemView(String productId, int quantity, BigDecimal unitPrice, BigDecimal lineTotal) {
    }

    public record CartSummaryResponse(String userId, List<CartItemView> items, BigDecimal grandTotal) {
    }
}
