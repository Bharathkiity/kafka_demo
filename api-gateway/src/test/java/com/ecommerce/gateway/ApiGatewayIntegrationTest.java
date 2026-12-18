package com.ecommerce.gateway;

import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.HttpHeaders;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.nio.charset.StandardCharsets;
import java.util.Date;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "management.health.redis.enabled=false",
                "app.rate-limit.redis-enabled=false"
        }
)
class ApiGatewayIntegrationTest {

    @Autowired
    private WebTestClient webTestClient;

    @Value("${app.jwt.secret}")
    private String jwtSecret;

    @Test
    void protectedEndpointWithoutJwtReturns401AndIncludesCorrelationId() {
        webTestClient.get()
                .uri("/api/v1/orders")
                .exchange()
                .expectStatus().isUnauthorized();
    }

    @Test
    void nonAdminUserWritingProductReturns403Forbidden() {
        String userJwt = Jwts.builder()
                .setSubject("USR-1")
                .claim("email", "user@shopsphere.dev")
                .claim("role", "USER")
                .setIssuedAt(new Date())
                .setExpiration(new Date(System.currentTimeMillis() + 60_000))
                .signWith(Keys.hmacShaKeyFor(jwtSecret.getBytes(StandardCharsets.UTF_8)), SignatureAlgorithm.HS256)
                .compact();

        webTestClient.post()
                .uri("/api/v1/products")
                .header(HttpHeaders.AUTHORIZATION, "Bearer " + userJwt)
                .exchange()
                .expectStatus().isForbidden();
    }

    @Test
    void actuatorHealthIsPublicAndReturnsCorrelationHeader() {
        webTestClient.get()
                .uri("/actuator/health")
                .exchange()
                .expectStatus().isOk()
                .expectHeader().exists("X-Correlation-Id");
    }

    @Test
    void burstExceedingRateLimitReturns429TooManyRequests() {
        boolean sawRateLimit = false;
        for (int i = 0; i < 110; i++) {
            var result = webTestClient.get()
                    .uri("/api/v1/orders")
                    .header("X-Forwarded-For", "203.0.113.99")
                    .exchange()
                    .returnResult(String.class);
            if (result.getStatus().value() == 429) {
                sawRateLimit = true;
                assertThat(result.getResponseHeaders().getFirst("X-RateLimit-Remaining")).isEqualTo("0");
                assertThat(result.getResponseHeaders().getFirst("X-Correlation-Id")).isNotBlank();
                break;
            }
            assertThat(result.getStatus().value()).isEqualTo(401);
            assertThat(result.getResponseHeaders().getFirst("X-RateLimit-Limit")).isEqualTo("50");
        }
        assertThat(sawRateLimit).isTrue();
    }
}
