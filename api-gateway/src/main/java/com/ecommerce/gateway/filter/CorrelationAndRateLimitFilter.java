package com.ecommerce.gateway.filter;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.Ordered;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.http.server.reactive.ServerHttpRequest;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Generates/forwards X-Correlation-Id across all gateway endpoints and downstream microservices,
 * and applies distributed Redis-backed per-client Rate Limiting (returning 429 when exceeded),
 * with automatic fail-open in-memory fallback if Redis is unavailable.
 */
@Component
@Slf4j
public class CorrelationAndRateLimitFilter implements WebFilter, Ordered {

    public static final String CORRELATION_HEADER = "X-Correlation-Id";
    public static final String RATE_LIMIT_HEADER = "X-RateLimit-Limit";
    public static final String RATE_LIMIT_REMAINING_HEADER = "X-RateLimit-Remaining";

    private static final DefaultRedisScript<Long> RATE_LIMIT_SCRIPT = new DefaultRedisScript<>(
            "local c = redis.call('INCR', KEYS[1]); "
                    + "if c == 1 then redis.call('EXPIRE', KEYS[1], tonumber(ARGV[1])); end; "
                    + "return c;",
            Long.class
    );

    private final int requestsPerSecond;
    private final boolean redisEnabled;
    private final ReactiveStringRedisTemplate redisTemplate;
    private final ConcurrentHashMap<String, WindowCounter> fallbackWindows = new ConcurrentHashMap<>();

    public CorrelationAndRateLimitFilter(
            ObjectProvider<ReactiveStringRedisTemplate> redisProvider,
            @Value("${app.rate-limit.requests-per-second:50}") int requestsPerSecond,
            @Value("${app.rate-limit.redis-enabled:true}") boolean redisEnabled) {
        this.redisTemplate = redisProvider.getIfAvailable();
        this.requestsPerSecond = requestsPerSecond;
        this.redisEnabled = redisEnabled;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        ServerHttpRequest request = exchange.getRequest();
        String path = request.getURI().getPath();
        String correlationId = request.getHeaders().getFirst(CORRELATION_HEADER);
        if (correlationId == null || correlationId.isBlank()) {
            correlationId = "CORR-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
        }
        final String resolvedCorrelationId = correlationId;

        if (path.startsWith("/actuator/")) {
            attachResponseHeaders(exchange, resolvedCorrelationId, -1L);
            return continueWithCorrelationId(exchange, chain, request, resolvedCorrelationId);
        }

        String clientKey = resolveClientKey(request);
        return checkRateLimit(clientKey).flatMap(decision -> {
            if (!decision.allowed()) {
                log.warn("Rate limit exceeded -> path={}, client={}, count={}/{}, correlationId={}",
                        path, clientKey, decision.currentCount(), requestsPerSecond, resolvedCorrelationId);
                var headers = exchange.getResponse().getHeaders();
                headers.set(CORRELATION_HEADER, resolvedCorrelationId);
                headers.set(RATE_LIMIT_HEADER, String.valueOf(requestsPerSecond));
                headers.set(RATE_LIMIT_REMAINING_HEADER, "0");
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }

            long remaining = Math.max(0L, requestsPerSecond - decision.currentCount());
            attachResponseHeaders(exchange, resolvedCorrelationId, remaining);
            log.info("Gateway request -> method={}, path={}, correlationId={}",
                    request.getMethod(), path, resolvedCorrelationId);

            return continueWithCorrelationId(exchange, chain, request, resolvedCorrelationId);
        });
    }

    private Mono<Void> continueWithCorrelationId(
            ServerWebExchange exchange,
            WebFilterChain chain,
            ServerHttpRequest request,
            String correlationId) {
        ServerHttpRequest mutated = request.mutate()
                .headers(headers -> headers.set(CORRELATION_HEADER, correlationId))
                .build();
        return chain.filter(exchange.mutate().request(mutated).build());
    }

    private void attachResponseHeaders(ServerWebExchange exchange, String correlationId, long remaining) {
        exchange.getResponse().beforeCommit(() -> {
            var headers = exchange.getResponse().getHeaders();
            if (!headers.containsKey(CORRELATION_HEADER)) {
                headers.set(CORRELATION_HEADER, correlationId);
            }
            if (remaining >= 0) {
                headers.set(RATE_LIMIT_HEADER, String.valueOf(requestsPerSecond));
                headers.set(RATE_LIMIT_REMAINING_HEADER, String.valueOf(remaining));
            }
            return Mono.empty();
        });
    }

    private Mono<RateDecision> checkRateLimit(String clientKey) {
        long currentSecond = Instant.now().getEpochSecond();
        if (!redisEnabled || redisTemplate == null) {
            return Mono.just(incrementInMemory(clientKey, currentSecond));
        }

        String redisKey = "gateway:rate-limit:" + clientKey + ":" + currentSecond;
        return redisTemplate.execute(RATE_LIMIT_SCRIPT, List.of(redisKey), List.of("2"))
                .next()
                .timeout(Duration.ofMillis(150))
                .map(count -> new RateDecision(count <= requestsPerSecond, count))
                .onErrorResume(ex -> {
                    log.debug("Redis rate limiter unavailable, failing over to local window for client={}: {}",
                            clientKey, ex.getMessage());
                    return Mono.just(incrementInMemory(clientKey, currentSecond));
                });
    }

    private String resolveClientKey(ServerHttpRequest request) {
        String forwardedFor = request.getHeaders().getFirst("X-Forwarded-For");
        if (forwardedFor != null && !forwardedFor.isBlank()) {
            return forwardedFor.split(",")[0].trim();
        }
        var remote = request.getRemoteAddress();
        return remote != null && remote.getAddress() != null
                ? remote.getAddress().getHostAddress()
                : "local-client";
    }

    private RateDecision incrementInMemory(String key, long currentSecond) {
        WindowCounter counter = fallbackWindows.compute(key, (k, existing) -> {
            if (existing == null || existing.epochSecond != currentSecond) {
                return new WindowCounter(currentSecond);
            }
            return existing;
        });
        int current = counter.count.incrementAndGet();
        return new RateDecision(current <= requestsPerSecond, current);
    }

    @Override
    public int getOrder() {
        return Ordered.HIGHEST_PRECEDENCE;
    }

    private record RateDecision(boolean allowed, long currentCount) {
    }

    private static final class WindowCounter {
        final long epochSecond;
        final AtomicInteger count = new AtomicInteger(0);

        WindowCounter(long epochSecond) {
            this.epochSecond = epochSecond;
        }
    }
}
