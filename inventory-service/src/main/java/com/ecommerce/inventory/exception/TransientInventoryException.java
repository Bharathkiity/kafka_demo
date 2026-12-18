package com.ecommerce.inventory.exception;

/**
 * Simulates a temporary downstream/warehouse failure (e.g., transient DB lock or external API blip)
 * that SHOULD be retried via @RetryableTopic non-blocking retry topics.
 */
public class TransientInventoryException extends RuntimeException {

    public TransientInventoryException(String message) {
        super(message);
    }
}
