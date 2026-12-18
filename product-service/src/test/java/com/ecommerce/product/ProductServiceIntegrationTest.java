package com.ecommerce.product;

import com.ecommerce.product.dto.ProductDtos;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:product_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.cache.type=simple"
})
class ProductServiceIntegrationTest {

    @TempDir
    static Path tempUploadDir;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("app.files.upload-dir", () -> tempUploadDir.toAbsolutePath().toString());
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void paginationCategoryFilterAndCacheAsideCrudWork() {
        ResponseEntity<Map> pageResp = restTemplate.getForEntity(
                "/api/v1/products?category=Accessories&page=0&size=2&sort=price,asc", Map.class);
        assertThat(pageResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<?> content = (List<?>) pageResp.getBody().get("content");
        assertThat(content).hasSize(2);

        ResponseEntity<ProductDtos.ProductDto> laptop = restTemplate.getForEntity(
                "/api/v1/products/LAPTOP-101", ProductDtos.ProductDto.class);
        assertThat(laptop.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(laptop.getBody().getPrice()).isEqualByComparingTo("1000.00");
        assertThat(laptop.getBody().getCreatedAt()).isNotNull();

        var created = restTemplate.postForEntity("/api/v1/products",
                new ProductDtos.CreateProductRequest("WEBCAM-77", "4K Webcam", "Studio cam", "Accessories", new BigDecimal("120.00")),
                ProductDtos.ProductDto.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        restTemplate.exchange("/api/v1/products/WEBCAM-77", HttpMethod.DELETE, null, Void.class);
        ResponseEntity<Map> afterDelete = restTemplate.getForEntity("/api/v1/products/WEBCAM-77", Map.class);
        assertThat(afterDelete.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void dynamicSpecificationSearchFiltersByKeywordCategoryAndPrice() {
        ResponseEntity<ProductDtos.PaginatedResponse<ProductDtos.ProductDto>> resp = restTemplate.exchange(
                "/api/v1/products/search?keyword=keyboard&category=Accessories&minPrice=50&maxPrice=150&page=0&size=5",
                HttpMethod.GET,
                null,
                new ParameterizedTypeReference<>() {
                }
        );

        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
        ProductDtos.PaginatedResponse<ProductDtos.ProductDto> body = resp.getBody();
        assertThat(body).isNotNull();
        assertThat(body.getItems()).extracting(ProductDtos.ProductDto::getProductId)
                .containsExactly("KEYBOARD-303");
        assertThat(body.getTotalElements()).isEqualTo(1);
        assertThat(body.isFirstPage()).isTrue();
    }

    @Test
    void multipartImageUploadSavesFileMetaDataAndServesImage() {
        byte[] sampleBytes = new byte[]{1, 2, 3, 4, 5, 6};
        ByteArrayResource resource = new ByteArrayResource(sampleBytes) {
            @Override
            public String getFilename() {
                return "gaming-laptop.png";
            }
        };

        HttpHeaders partHeaders = new HttpHeaders();
        partHeaders.setContentType(MediaType.IMAGE_PNG);

        MultiValueMap<String, Object> multipartBody = new LinkedMultiValueMap<>();
        multipartBody.add("file", new HttpEntity<>(resource, partHeaders));

        HttpHeaders requestHeaders = new HttpHeaders();
        requestHeaders.setContentType(MediaType.MULTIPART_FORM_DATA);

        ResponseEntity<ProductDtos.ProductDto> uploadResp = restTemplate.postForEntity(
                "/api/v1/products/LAPTOP-101/images",
                new HttpEntity<>(multipartBody, requestHeaders),
                ProductDtos.ProductDto.class
        );

        assertThat(uploadResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(uploadResp.getBody()).isNotNull();
        assertThat(uploadResp.getBody().getImageUrls()).hasSize(1);
        String imageUrl = uploadResp.getBody().getImageUrls().get(0);
        assertThat(imageUrl).startsWith("/api/v1/products/images/LAPTOP-101-");

        ResponseEntity<byte[]> downloaded = restTemplate.getForEntity(imageUrl, byte[].class);
        assertThat(downloaded.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(downloaded.getBody()).isEqualTo(sampleBytes);
    }

    @Test
    void cursorBasedScrollPaginationFetchesSequentialWindowsWithoutDuplicates() {
        List<String> collectedIds = new ArrayList<>();
        String cursor = null;
        int windowCount = 0;

        do {
            String url = cursor == null
                    ? "/api/v1/products/scroll?size=2&sortBy=price&direction=ASC"
                    : "/api/v1/products/scroll?size=2&sortBy=price&direction=ASC&scrollId=" + cursor;

            ResponseEntity<ProductDtos.ScrollResponse<ProductDtos.ProductDto>> resp = restTemplate.exchange(
                    url,
                    HttpMethod.GET,
                    null,
                    new ParameterizedTypeReference<>() {
                    }
            );

            assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
            ProductDtos.ScrollResponse<ProductDtos.ProductDto> body = resp.getBody();
            assertThat(body).isNotNull();
            body.getItems().forEach(item -> collectedIds.add(item.getProductId()));
            cursor = body.getNextScrollId();
            windowCount++;
            assertThat(windowCount).isLessThan(10);
            if (!body.isHasNext()) {
                assertThat(cursor).isNull();
                break;
            }
            assertThat(cursor).isNotBlank();
        } while (true);

        assertThat(windowCount).isGreaterThanOrEqualTo(3);
        assertThat(collectedIds).doesNotHaveDuplicates();
        assertThat(collectedIds).contains("MOUSE-202", "KEYBOARD-303", "HEADSET-505", "MONITOR-404", "LAPTOP-101");
    }

    @Test
    void invalidScrollIdReturnsBadRequest() {
        ResponseEntity<Map> resp = restTemplate.getForEntity(
                "/api/v1/products/scroll?size=2&scrollId=not-a-valid-cursor", Map.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }
}
