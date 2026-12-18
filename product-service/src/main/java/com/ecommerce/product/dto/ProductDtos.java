package com.ecommerce.product.dto;

import com.ecommerce.product.entity.FileMetaData;
import com.ecommerce.product.entity.ProductEntity;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.domain.Page;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public final class ProductDtos {

    private ProductDtos() {
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ProductDto implements Serializable {
        private String productId;
        private String name;
        private String description;
        private String category;
        private BigDecimal price;
        private boolean active;
        private Instant createdAt;
        private Instant updatedAt;
        @Builder.Default
        private List<String> imageUrls = new ArrayList<>();

        public static ProductDto from(ProductEntity e) {
            List<String> urls = e.getImages() == null
                    ? List.of()
                    : e.getImages().stream().map(FileMetaData::getImageUrl).toList();
            return ProductDto.builder()
                    .productId(e.getProductId())
                    .name(e.getName())
                    .description(e.getDescription())
                    .category(e.getCategory())
                    .price(e.getPrice())
                    .active(e.isActive())
                    .createdAt(e.getCreatedAt())
                    .updatedAt(e.getUpdatedAt())
                    .imageUrls(new ArrayList<>(urls))
                    .build();
        }
    }

    public record CreateProductRequest(
            @NotBlank String productId,
            @NotBlank String name,
            String description,
            @NotBlank String category,
            @NotNull @DecimalMin("0.01") BigDecimal price
    ) {
    }

    public record UpdateProductRequest(
            String name,
            String description,
            String category,
            @DecimalMin("0.01") BigDecimal price
    ) {
    }

    public record FileUploadResult(
            String objectKey,
            String originalFileName,
            String contentType,
            long sizeBytes,
            String storageProvider,
            String imageUrl
    ) {
        public static FileUploadResult from(FileMetaData meta) {
            return new FileUploadResult(
                    meta.getObjectKey(),
                    meta.getOriginalFileName(),
                    meta.getContentType(),
                    meta.getSizeBytes(),
                    meta.getStorageProvider(),
                    meta.getImageUrl()
            );
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class PaginatedResponse<T> {
        private List<T> items;
        private long totalElements;
        private int currentPage;
        private int totalPages;
        private int pageSize;
        private boolean firstPage;
        private boolean lastPage;

        public static <E, D> PaginatedResponse<D> fromPage(Page<E> page, java.util.function.Function<E, D> mapper) {
            return PaginatedResponse.<D>builder()
                    .items(page.getContent().stream().map(mapper).toList())
                    .totalElements(page.getTotalElements())
                    .currentPage(page.getNumber())
                    .totalPages(page.getTotalPages())
                    .pageSize(page.getSize())
                    .firstPage(page.isFirst())
                    .lastPage(page.isLast())
                    .build();
        }
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @Builder
    public static class ScrollResponse<T> {
        private List<T> items;
        private String nextScrollId;
        private boolean hasNext;
        private int size;
    }
}
