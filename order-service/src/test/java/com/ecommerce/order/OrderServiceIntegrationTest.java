package com.ecommerce.order;

import com.ecommerce.order.dto.CreateOrderRequest;
import com.ecommerce.order.dto.NPlusOneComparisonResponse;
import com.ecommerce.order.dto.OrderResponse;
import com.ecommerce.order.entity.OrderEntity;
import com.ecommerce.order.entity.OutboxEventEntity;
import com.ecommerce.order.repository.OrderRepository;
import com.ecommerce.order.repository.OutboxEventRepository;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 3, topics = { "order-events", "payment-events", "inventory-commands", "inventory-events" })
@TestPropertySource(properties = {
                "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
                "spring.datasource.url=jdbc:h2:mem:order_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
                "spring.datasource.driver-class-name=org.h2.Driver",
                "spring.datasource.username=sa",
                "spring.datasource.password=",
                "spring.jpa.hibernate.ddl-auto=create-drop",
                "app.outbox.poll-delay-ms=200"
})
@DirtiesContext
class OrderServiceIntegrationTest {

        @Autowired
        private TestRestTemplate restTemplate;

        @Autowired
        private OrderRepository orderRepository;

        @Autowired
        private OutboxEventRepository outboxEventRepository;

        @Autowired
        private EmbeddedKafkaBroker embeddedKafkaBroker;

        @Autowired
        private KafkaListenerEndpointRegistry listenerEndpointRegistry;

        @Autowired
        private ObjectMapper objectMapper;

        private KafkaTemplate<String, String> testProducer;

        @BeforeEach
        void setUp() {
                for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
                        ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
                }
                outboxEventRepository.deleteAll();
                orderRepository.deleteAll();

                Map<String, Object> prodProps = KafkaTestUtils.producerProps(embeddedKafkaBroker);
                testProducer = new KafkaTemplate<>(
                                new DefaultKafkaProducerFactory<>(prodProps, new StringSerializer(),
                                                new StringSerializer()));
        }

        @Test
        void transactionalOutboxAndSagaHappyPathAndCompensationWorkEndToEnd() throws Exception {
                Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("test-order-verifier", "true",
                                embeddedKafkaBroker);
                consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
                try (Consumer<String, String> testConsumer = new DefaultKafkaConsumerFactory<>(
                                consumerProps, new StringDeserializer(), new StringDeserializer()).createConsumer()) {
                        embeddedKafkaBroker.consumeFromAllEmbeddedTopics(testConsumer);

                        // 1. Place order -> OutboxRelayScheduler publishes ORDER_CREATED
                        ResponseEntity<OrderResponse> response = restTemplate.postForEntity(
                                        "/api/orders",
                                        new CreateOrderRequest("LAPTOP-101", 2, null),
                                        OrderResponse.class);
                        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
                        String orderId = response.getBody().orderId();

                        ConsumerRecord<String, String> orderCreatedRecord = waitForTopicRecord(testConsumer,
                                        "order-events", orderId, "ORDER_CREATED");
                        JsonNode createdJson = objectMapper.readTree(orderCreatedRecord.value());
                        assertThat(createdJson.get("quantity").asInt()).isEqualTo(2);

                        awaitCondition(5000, () -> {
                                OrderEntity o = orderRepository.findByOrderId(orderId).orElse(null);
                                return o != null && "PUBLISHED".equals(o.getPublishStatus());
                        });

                        // 2. Simulate Payment Service replying PAYMENT_COMPLETED -> Saga sends
                        // RESERVE_STOCK
                        String paymentOk = """
                                        {"eventId":"EVT-PAY-1","orderId":"%s","paymentId":"PAY-1","productId":"LAPTOP-101","quantity":2,"amount":2000.00,"status":"PAYMENT_COMPLETED","reason":null,"createdAt":"2026-12-14T10:00:00Z"}
                                        """
                                        .formatted(orderId);
                        testProducer.send(new ProducerRecord<>("payment-events", orderId, paymentOk)).get();

                        ConsumerRecord<String, String> reserveRecord = waitForTopicRecord(testConsumer,
                                        "inventory-commands", orderId, "RESERVE_STOCK");
                        assertThat(reserveRecord.key()).isEqualTo(orderId);

                        awaitCondition(5000, () -> "INVENTORY_PENDING".equals(
                                        orderRepository.findByOrderId(orderId).orElseThrow().getStatus()));

                        // 3. Simulate Inventory Service replying STOCK_FAILED -> Saga compensates with
                        // ORDER_CANCELLED
                        String stockFailed = """
                                        {"eventId":"EVT-INV-1","orderId":"%s","productId":"LAPTOP-101","quantity":2,"status":"STOCK_FAILED","reason":"Insufficient stock","createdAt":"2026-12-14T10:00:02Z"}
                                        """
                                        .formatted(orderId);
                        testProducer.send(new ProducerRecord<>("inventory-events", orderId, stockFailed)).get();

                        waitForTopicRecord(testConsumer, "order-events", orderId, "ORDER_CANCELLED");

                        awaitCondition(5000, () -> {
                                OrderEntity o = orderRepository.findByOrderId(orderId).orElseThrow();
                                return "CANCELLED".equals(o.getStatus())
                                                && "Insufficient stock".equals(o.getFailureReason());
                        });
                        assertThat(outboxEventRepository.findAll())
                                        .extracting(OutboxEventEntity::getStatus)
                                        .containsOnly("SENT");
                }
        }

        @Test
        void nPlusOneVsAllOptimizationsShowExactSqlReduction() {
                restTemplate.postForEntity("/api/orders/bulk?count=4",
                                new CreateOrderRequest("MOUSE-202", 1, null), OrderResponse[].class);

                NPlusOneComparisonResponse nPlusOne = restTemplate.getForObject(
                                "/api/orders/demo-n-plus-1", NPlusOneComparisonResponse.class);
                NPlusOneComparisonResponse optimized = restTemplate.getForObject(
                                "/api/orders/demo-optimized", NPlusOneComparisonResponse.class);
                NPlusOneComparisonResponse entityGraph = restTemplate.getForObject(
                                "/api/orders/demo-entity-graph", NPlusOneComparisonResponse.class);
                NPlusOneComparisonResponse dtoProjection = restTemplate.getForObject(
                                "/api/orders/demo-dto-projection", NPlusOneComparisonResponse.class);
                NPlusOneComparisonResponse pagedTwoStep = restTemplate.getForObject(
                                "/api/orders/demo-paged-optimized?page=0&size=2", NPlusOneComparisonResponse.class);

                assertThat(nPlusOne.ordersCount()).isEqualTo(4);
                assertThat(nPlusOne.sqlQueriesExecuted()).isGreaterThanOrEqualTo(5); // 1 + 4 queries
                assertThat(optimized.ordersCount()).isEqualTo(4);
                assertThat(optimized.sqlQueriesExecuted()).isEqualTo(1);
                assertThat(entityGraph.ordersCount()).isEqualTo(4);
                assertThat(entityGraph.sqlQueriesExecuted()).isEqualTo(1);
                assertThat(dtoProjection.ordersCount()).isEqualTo(4);
                assertThat(dtoProjection.sqlQueriesExecuted()).isEqualTo(1);
                assertThat(pagedTwoStep.ordersCount()).isEqualTo(2);
                assertThat(pagedTwoStep.sqlQueriesExecuted()).isLessThanOrEqualTo(3); // 1 ID page + optional count + 1
                                                                                      // JOIN FETCH IN
        }

        @Test
        void apiIdempotencyKeyPreventsDuplicateOrderCreation() {
                HttpHeaders headers = new HttpHeaders();
                headers.set("Idempotency-Key", "IDEMP-TEST-99");
                headers.set("X-User-Id", "USR-99");

                ResponseEntity<OrderResponse> first = restTemplate.exchange(
                                "/api/v1/orders",
                                HttpMethod.POST,
                                new HttpEntity<>(new CreateOrderRequest("LAPTOP-101", 1, null), headers),
                                OrderResponse.class);
                ResponseEntity<OrderResponse> second = restTemplate.exchange(
                                "/api/v1/orders",
                                HttpMethod.POST,
                                new HttpEntity<>(new CreateOrderRequest("LAPTOP-101", 1, null), headers),
                                OrderResponse.class);

                assertThat(first.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
                assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
                assertThat(second.getBody().orderId()).isEqualTo(first.getBody().orderId());
                assertThat(orderRepository.count()).isEqualTo(1);
        }

        @Test
        void cancellingConfirmedOrderQueuesOrderCancelledAndReleaseStockViaOutbox() throws Exception {
                ResponseEntity<OrderResponse> created = restTemplate.postForEntity(
                                "/api/v1/orders",
                                new CreateOrderRequest("LAPTOP-101", 2, null),
                                OrderResponse.class);
                String orderId = created.getBody().orderId();

                OrderEntity entity = orderRepository.findByOrderId(orderId).orElseThrow();
                entity.setStatus("CONFIRMED");
                orderRepository.save(entity);

                ResponseEntity<OrderResponse> cancelled = restTemplate.postForEntity(
                                "/api/v1/orders/" + orderId + "/cancel?reason=CustomerCancel",
                                null,
                                OrderResponse.class);
                assertThat(cancelled.getStatusCode()).isEqualTo(HttpStatus.OK);
                assertThat(cancelled.getBody().status()).isEqualTo("CANCELLED");

                awaitCondition(5000, () -> outboxEventRepository.findAll().stream()
                                .filter(e -> orderId.equals(e.getAggregateId()) && "SENT".equals(e.getStatus()))
                                .map(OutboxEventEntity::getEventType)
                                .toList()
                                .containsAll(java.util.List.of("ORDER_CREATED", "ORDER_CANCELLED", "RELEASE_STOCK")));
        }

        @Test
        void searchOrdersByStatusSupportsCaseInsensitivePaginationAndRejectsInvalidStatus() throws Exception {
                restTemplate.postForEntity("/api/v1/orders", new CreateOrderRequest("LAPTOP-101", 1, null),
                                OrderResponse.class);
                ResponseEntity<OrderResponse> toCancel = restTemplate.postForEntity(
                                "/api/v1/orders", new CreateOrderRequest("MOUSE-202", 2, null), OrderResponse.class);
                restTemplate.postForEntity(
                                "/api/v1/orders/" + toCancel.getBody().orderId() + "/cancel?reason=SupportTest",
                                null,
                                OrderResponse.class);

                ResponseEntity<String> validSearch = restTemplate.getForEntity(
                                "/api/v1/orders/search?status=cancelled&page=0&size=500",
                                String.class);
                assertThat(validSearch.getStatusCode()).isEqualTo(HttpStatus.OK);
                JsonNode validJson = objectMapper.readTree(validSearch.getBody());
                assertThat(validJson.get("content").size()).isEqualTo(1);
                assertThat(validJson.get("content").get(0).get("status").asText()).isEqualTo("CANCELLED");
                assertThat(validJson.get("pageable").get("pageSize").asInt()).isEqualTo(50);

                ResponseEntity<String> blankStatus = restTemplate.getForEntity(
                                "/api/v1/orders/search?status=   ",
                                String.class);
                assertThat(blankStatus.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

                ResponseEntity<String> unsupportedStatus = restTemplate.getForEntity(
                                "/api/v1/orders/search?status=INVALID_XYZ",
                                String.class);
                assertThat(unsupportedStatus.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        }

        @Test
        void rejectsNonPositiveUnitPriceAndNormalizesProductId() throws Exception {
                ResponseEntity<String> invalidPrice = restTemplate.postForEntity(
                                "/api/v1/orders",
                                new CreateOrderRequest("LAPTOP-101", 2, new java.math.BigDecimal("-500.00")),
                                String.class);
                assertThat(invalidPrice.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);

                ResponseEntity<OrderResponse> normalized = restTemplate.postForEntity(
                                "/api/v1/orders",
                                new CreateOrderRequest(" laptop-101 ", 2, null),
                                OrderResponse.class);
                assertThat(normalized.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
                assertThat(normalized.getBody().productId()).isEqualTo("LAPTOP-101");
                assertThat(normalized.getBody().amount()).isEqualByComparingTo("2000.00");
        }

        private ConsumerRecord<String, String> waitForTopicRecord(
                        Consumer<String, String> consumer, String topic, String key, String expectedEventType)
                        throws Exception {
                long deadline = System.currentTimeMillis() + 8000;
                while (System.currentTimeMillis() < deadline) {
                        var records = KafkaTestUtils.getRecords(consumer, Duration.ofMillis(300));
                        for (ConsumerRecord<String, String> rec : records.records(topic)) {
                                if (key.equals(rec.key()) && rec.value().contains(expectedEventType)) {
                                        return rec;
                                }
                        }
                }
                throw new AssertionError("Did not receive " + expectedEventType + " on " + topic + " for key=" + key);
        }

        private void awaitCondition(long timeoutMs, BooleanSupplierWithException condition) throws Exception {
                long deadline = System.currentTimeMillis() + timeoutMs;
                while (System.currentTimeMillis() < deadline) {
                        if (condition.getAsBoolean()) {
                                return;
                        }
                        Thread.sleep(100);
                }
                throw new AssertionError("Condition not met within " + timeoutMs + " ms");
        }

        @FunctionalInterface
        interface BooleanSupplierWithException {
                boolean getAsBoolean() throws Exception;
        }
}
