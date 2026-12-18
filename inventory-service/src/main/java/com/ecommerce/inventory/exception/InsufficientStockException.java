package com.ecommerce.inventory.exception;

/**
 * Thrown when an order asks for more stock than available (or an unknown product).
 * Triggers retry + Dead Letter Topic routing in DefaultErrorHandler.
 */
public class InsufficientStockException extends RuntimeException {

    public InsufficientStockException(String message) {
        super(message);
    }
}
