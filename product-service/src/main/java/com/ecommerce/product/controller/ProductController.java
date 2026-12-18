package com.ecommerce.product.controller;

import com.ecommerce.product.dto.ProductDtos;
import com.ecommerce.product.service.ProductService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.Resource;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.web.PageableDefault;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MaxUploadSizeExceededException;
import org.springframework.web.multipart.MultipartFile;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

@RestController
@RequestMapping("/api/v1")
@RequiredArgsConstructor
public class ProductController {

    private final ProductService productService;

    @GetMapping("/products")
    public ResponseEntity<Page<ProductDtos.ProductDto>> listProducts(
            @RequestParam(required = false) String category,
            @PageableDefault(size = 10, sort = "price", direction = Sort.Direction.ASC) Pageable pageable) {
        return ResponseEntity.ok(productService.listProducts(category, pageable));
    }

    /**
     * Scalable dynamic Product Listing API using Spring Data JPA Specification + Pageable.
     * Example: GET /api/v1/products/search?keyword=laptop&category=Laptops&minPrice=500&maxPrice=2000&page=0&size=5&sort=price,asc
     */
    @GetMapping("/products/search")
    public ResponseEntity<ProductDtos.PaginatedResponse<ProductDtos.ProductDto>> searchProducts(
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) String category,
            @RequestParam(required = false) BigDecimal minPrice,
            @RequestParam(required = false) BigDecimal maxPrice,
            @RequestParam(required = false) Boolean active,
            @PageableDefault(size = 10, sort = "price", direction = Sort.Direction.ASC) Pageable pageable) {
        return ResponseEntity.ok(
                productService.searchProducts(keyword, category, minPrice, maxPrice, active, pageable));
    }

    /**
     * Cursor-Based (Scroll) Infinite Scroll Listing using Spring Data ScrollPosition API.
     * Example 1st call: GET /api/v1/products/scroll?size=2&sortBy=price&direction=ASC
     * Example 2nd call: GET /api/v1/products/scroll?size=2&sortBy=price&direction=ASC&scrollId=<nextScrollId>
     */
    @GetMapping("/products/scroll")
    public ResponseEntity<ProductDtos.ScrollResponse<ProductDtos.ProductDto>> scrollProducts(
            @RequestParam(required = false) String scrollId,
            @RequestParam(defaultValue = "10") int size,
            @RequestParam(required = false) String keyword,
            @RequestParam(required = false) String category,
            @RequestParam(required = false) BigDecimal minPrice,
            @RequestParam(required = false) BigDecimal maxPrice,
            @RequestParam(required = false) Boolean active,
            @RequestParam(defaultValue = "price") String sortBy,
            @RequestParam(defaultValue = "ASC") Sort.Direction direction) {
        return ResponseEntity.ok(productService.scrollProducts(
                scrollId, size, keyword, category, minPrice, maxPrice, active, sortBy, direction));
    }

    @GetMapping("/products/{productId}")
    public ResponseEntity<ProductDtos.ProductDto> getProduct(@PathVariable String productId) {
        return ResponseEntity.ok(productService.getProduct(productId));
    }

    @PostMapping("/products")
    public ResponseEntity<ProductDtos.ProductDto> createProduct(
            @Valid @RequestBody ProductDtos.CreateProductRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(productService.createProduct(request));
    }

    @PatchMapping("/products/{productId}")
    public ResponseEntity<ProductDtos.ProductDto> updateProduct(
            @PathVariable String productId,
            @Valid @RequestBody ProductDtos.UpdateProductRequest request) {
        return ResponseEntity.ok(productService.updateProduct(productId, request));
    }

    /**
     * Upload a product image (MultipartFile) -> store file on disk/cloud & save FileMetaData in product_db.
     */
    @PostMapping(value = "/products/{productId}/images", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<ProductDtos.ProductDto> uploadProductImage(
            @PathVariable String productId,
            @RequestParam("file") MultipartFile file) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(productService.uploadProductImage(productId, file));
    }

    @GetMapping("/products/{productId}/images")
    public ResponseEntity<List<ProductDtos.FileUploadResult>> getProductImageMetadata(@PathVariable String productId) {
        return ResponseEntity.ok(productService.getProductImages(productId));
    }

    @GetMapping("/products/images/{objectKey}")
    public ResponseEntity<Resource> downloadProductImage(@PathVariable String objectKey) {
        ProductService.LoadedImage loaded = productService.loadProductImage(objectKey);
        return ResponseEntity.ok()
                .contentType(MediaType.parseMediaType(loaded.contentType()))
                .header(HttpHeaders.CACHE_CONTROL, "max-age=3600")
                .body(loaded.resource());
    }

    @DeleteMapping("/products/{productId}")
    public ResponseEntity<Void> deleteProduct(@PathVariable String productId) {
        productService.deleteProduct(productId);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/categories")
    public ResponseEntity<List<String>> getCategories() {
        return ResponseEntity.ok(productService.getCategories());
    }

    @ExceptionHandler(NoSuchElementException.class)
    public ResponseEntity<Map<String, String>> handleNotFound(NoSuchElementException ex) {
        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(Map.of("error", ex.getMessage()));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<Map<String, String>> handleBadRequest(IllegalArgumentException ex) {
        return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(Map.of("error", ex.getMessage()));
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    public ResponseEntity<Map<String, String>> handleMaxSize(MaxUploadSizeExceededException ex) {
        return ResponseEntity.status(HttpStatus.PAYLOAD_TOO_LARGE)
                .body(Map.of("error", "Uploaded file exceeds 10MB limit"));
    }
}
