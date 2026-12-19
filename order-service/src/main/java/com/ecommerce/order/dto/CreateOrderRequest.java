package com.ecommerce.order.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.math.BigDecimal;

public record CreateOrderRequest(
                @NotBlank(message = "productId must not be blank (e.g., LAPTOP-101)") String productId,

                @Min(value = 1, message = "quantity must be at least 1") int quantity,

                @DecimalMin(value = "0.01", message = "unitPrice must be greater than 0") BigDecimal unitPrice) {
}
