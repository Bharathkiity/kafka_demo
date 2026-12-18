package com.ecommerce.cart;

import com.ecommerce.cart.dto.CartDtos;
import com.ecommerce.cart.repository.CartItemRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(partitions = 3, topics = {"order-events"})
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:cart_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
@DirtiesContext
class CartServiceIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private CartItemRepository cartItemRepository;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private KafkaListenerEndpointRegistry listenerEndpointRegistry;

    private KafkaTemplate<String, String> testProducer;

    @BeforeEach
    void setUp() {
        for (MessageListenerContainer container : listenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, embeddedKafkaBroker.getPartitionsPerTopic());
        }
        cartItemRepository.deleteAll();

        Map<String, Object> props = KafkaTestUtils.producerProps(embeddedKafkaBroker);
        testProducer = new KafkaTemplate<>(
                new DefaultKafkaProducerFactory<>(props, new StringSerializer(), new StringSerializer()));
    }

    @Test
    void cartCrudAndKafkaOrderConfirmedAutoClearWork() throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "USR-CART-1");

        ResponseEntity<CartDtos.CartSummaryResponse> added = restTemplate.exchange(
                "/api/v1/cart/items",
                HttpMethod.POST,
                new HttpEntity<>(new CartDtos.AddCartItemRequest("LAPTOP-101", 2, new BigDecimal("1000.00")), headers),
                CartDtos.CartSummaryResponse.class);
        assertThat(added.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(added.getBody().grandTotal()).isEqualByComparingTo("2000.00");

        // Publish ORDER_CONFIRMED for USR-CART-1 -> CartOrderConsumer clears cart automatically
        String confirmed = """
                {"eventId":"EVT-C1","orderId":"ORD-C1","userId":"USR-CART-1","productId":"LAPTOP-101","quantity":2,"amount":2000.00,"eventType":"ORDER_CONFIRMED","reason":null,"createdAt":"2026-12-14T12:00:00Z"}
                """;
        testProducer.send(new ProducerRecord<>("order-events", "ORD-C1", confirmed)).get();

        long deadline = System.currentTimeMillis() + 6000;
        while (System.currentTimeMillis() < deadline && !cartItemRepository.findByUserId("USR-CART-1").isEmpty()) {
            Thread.sleep(100);
        }
        assertThat(cartItemRepository.findByUserId("USR-CART-1")).isEmpty();
    }
}
