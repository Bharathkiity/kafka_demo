package com.ecommerce.product.service;

import com.ecommerce.product.dto.ProductDtos;
import com.ecommerce.product.entity.FileMetaData;
import com.ecommerce.product.entity.ProductEntity;
import com.ecommerce.product.repository.FileMetaDataRepository;
import com.ecommerce.product.repository.ProductRepository;
import com.ecommerce.product.repository.ProductSpecification;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.core.io.Resource;
import org.springframework.data.domain.KeysetScrollPosition;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.ScrollPosition;
import org.springframework.data.domain.Sort;
import org.springframework.data.domain.Window;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@Service
@RequiredArgsConstructor
@Slf4j
public class ProductService {

    private final ProductRepository productRepository;
    private final FileMetaDataRepository fileMetaDataRepository;
    private final ImageStorageService imageStorageService;
    private final ObjectMapper objectMapper;

    @Transactional(readOnly = true)
    public Page<ProductDtos.ProductDto> listProducts(String category, Pageable pageable) {
        Page<ProductEntity> page = (category != null && !category.isBlank())
                ? productRepository.findByActiveTrueAndCategoryIgnoreCase(category, pageable)
                : productRepository.findByActiveTrue(pageable);
        return page.map(ProductDtos.ProductDto::from);
    }

    /**
     * Production listing endpoint using JPA Specification + Pageable + Custom PaginatedResponse DTO.
     * Batch-fetches product images via default_batch_fetch_size=20 (avoids N+1 while keeping SQL LIMIT).
     */
    @Transactional(readOnly = true)
    public ProductDtos.PaginatedResponse<ProductDtos.ProductDto> searchProducts(
            String keyword,
            String category,
            BigDecimal minPrice,
            BigDecimal maxPrice,
            Boolean active,
            Pageable pageable) {

        Specification<ProductEntity> spec = ProductSpecification.build(keyword, category, minPrice, maxPrice, active);
        Page<ProductEntity> page = productRepository.findAll(spec, pageable);
        return ProductDtos.PaginatedResponse.fromPage(page, ProductDtos.ProductDto::from);
    }

    /**
     * Cursor-Based (Keyset) Infinite Scroll using Spring Data ScrollPosition + Window.
     *
     * Why this beats OFFSET pagination at scale:
     * - No SELECT COUNT(*) query executed.
     * - No OFFSET 1000000 row skipping: Hibernate generates indexed WHERE (price, id) > (?, ?) LIMIT size+1.
     */
    @Transactional(readOnly = true)
    public ProductDtos.ScrollResponse<ProductDtos.ProductDto> scrollProducts(
            String scrollId,
            int size,
            String keyword,
            String category,
            BigDecimal minPrice,
            BigDecimal maxPrice,
            Boolean active,
            String sortBy,
            Sort.Direction direction) {

        int safeSize = Math.min(Math.max(size, 1), 50);
        Sort sort = buildCursorSort(sortBy, direction);
        KeysetScrollPosition position = decodeScrollId(scrollId);
        Specification<ProductEntity> spec = ProductSpecification.build(keyword, category, minPrice, maxPrice, active);

        Window<ProductEntity> window = productRepository.findBy(spec, query -> query
                .sortBy(sort)
                .limit(safeSize)
                .scroll(position));

        List<ProductDtos.ProductDto> items = window.getContent().stream()
                .map(ProductDtos.ProductDto::from)
                .toList();

        String nextScrollId = null;
        if (window.hasNext() && !window.isEmpty()) {
            ScrollPosition lastPos = window.positionAt(window.size() - 1);
            if (lastPos instanceof KeysetScrollPosition keyset) {
                nextScrollId = encodeScrollId(keyset);
            }
        }

        return ProductDtos.ScrollResponse.<ProductDtos.ProductDto>builder()
                .items(items)
                .nextScrollId(nextScrollId)
                .hasNext(window.hasNext())
                .size(items.size())
                .build();
    }

    private Sort buildCursorSort(String sortBy, Sort.Direction direction) {
        Sort.Direction dir = direction != null ? direction : Sort.Direction.ASC;
        if ("price".equalsIgnoreCase(sortBy)) {
            // Tie-breaker on unique id guarantees deterministic cursor order when multiple products share the same price
            return Sort.by(new Sort.Order(dir, "price"), new Sort.Order(dir, "id"));
        }
        return Sort.by(new Sort.Order(dir, "id"));
    }

    private String encodeScrollId(KeysetScrollPosition keyset) {
        try {
            String json = objectMapper.writeValueAsString(keyset.getKeys());
            return Base64.getUrlEncoder().withoutPadding()
                    .encodeToString(json.getBytes(StandardCharsets.UTF_8));
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to encode scroll cursor", ex);
        }
    }

    private KeysetScrollPosition decodeScrollId(String scrollId) {
        if (scrollId == null || scrollId.isBlank()) {
            return ScrollPosition.keyset();
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(scrollId.trim());
            Map<String, Object> raw = objectMapper.readValue(decoded, new TypeReference<>() {
            });
            Map<String, Object> typed = new LinkedHashMap<>();
            raw.forEach((k, v) -> {
                if ("id".equals(k) && v != null) {
                    typed.put(k, Long.valueOf(v.toString()));
                } else if ("price".equals(k) && v != null) {
                    typed.put(k, new BigDecimal(v.toString()));
                } else {
                    typed.put(k, v);
                }
            });
            return ScrollPosition.forward(typed);
        } catch (Exception ex) {
            throw new IllegalArgumentException("Invalid scrollId cursor token", ex);
        }
    }

    @Cacheable(value = "shop-products", key = "#productId")
    @Transactional(readOnly = true)
    public ProductDtos.ProductDto getProduct(String productId) {
        log.info("CACHE MISS -> querying product_db for productId={}", productId);
        ProductEntity entity = productRepository.findByProductIdAndActiveTrue(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
        return ProductDtos.ProductDto.from(entity);
    }

    @CachePut(value = "shop-products", key = "#result.productId")
    @Transactional
    public ProductDtos.ProductDto createProduct(ProductDtos.CreateProductRequest request) {
        ProductEntity saved = productRepository.save(ProductEntity.builder()
                .productId(request.productId())
                .name(request.name())
                .description(request.description())
                .category(request.category())
                .price(request.price())
                .active(true)
                .build());
        return ProductDtos.ProductDto.from(saved);
    }

    @CachePut(value = "shop-products", key = "#productId")
    @Transactional
    public ProductDtos.ProductDto updateProduct(String productId, ProductDtos.UpdateProductRequest request) {
        ProductEntity entity = productRepository.findByProductIdAndActiveTrue(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
        if (request.name() != null) {
            entity.setName(request.name());
        }
        if (request.description() != null) {
            entity.setDescription(request.description());
        }
        if (request.category() != null) {
            entity.setCategory(request.category());
        }
        if (request.price() != null) {
            entity.setPrice(request.price());
        }
        return ProductDtos.ProductDto.from(productRepository.save(entity));
    }

    /**
     * Uploads a MultipartFile image to storage (local/S3/Cloudinary), saves lightweight FileMetaData
     * in product_db.product_file_metadata, and refreshes Redis Cache-Aside (@CachePut) with updated imageUrls.
     */
    @CachePut(value = "shop-products", key = "#productId")
    @Transactional
    public ProductDtos.ProductDto uploadProductImage(String productId, MultipartFile file) {
        ProductEntity product = productRepository.findByProductIdAndActiveTrue(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));

        ImageStorageService.StoredObject stored = imageStorageService.store(productId, file);
        int nextSortOrder = product.getImages() != null ? product.getImages().size() : 0;

        FileMetaData meta = FileMetaData.builder()
                .objectKey(stored.objectKey())
                .originalFileName(stored.originalFileName())
                .contentType(stored.contentType())
                .sizeBytes(stored.sizeBytes())
                .storageProvider(stored.storageProvider())
                .imageUrl(stored.imageUrl())
                .sortOrder(nextSortOrder)
                .build();

        product.addImage(meta);
        ProductEntity saved = productRepository.save(product);
        return ProductDtos.ProductDto.from(saved);
    }

    @Transactional(readOnly = true)
    public List<ProductDtos.FileUploadResult> getProductImages(String productId) {
        return fileMetaDataRepository.findByProductProductIdOrderBySortOrderAsc(productId).stream()
                .map(ProductDtos.FileUploadResult::from)
                .toList();
    }

    @Transactional(readOnly = true)
    public LoadedImage loadProductImage(String objectKey) {
        FileMetaData meta = fileMetaDataRepository.findByObjectKey(objectKey)
                .orElseThrow(() -> new NoSuchElementException("Image metadata not found: " + objectKey));
        Resource resource = imageStorageService.loadAsResource(objectKey);
        return new LoadedImage(meta.getContentType(), resource);
    }

    @CacheEvict(value = "shop-products", key = "#productId")
    @Transactional
    public void deleteProduct(String productId) {
        ProductEntity entity = productRepository.findByProductIdAndActiveTrue(productId)
                .orElseThrow(() -> new NoSuchElementException("Product not found: " + productId));
        entity.setActive(false);
        productRepository.save(entity);
    }

    public List<String> getCategories() {
        return productRepository.findDistinctCategories();
    }

    public record LoadedImage(String contentType, Resource resource) {
    }
}
