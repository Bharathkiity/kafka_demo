package com.ecommerce.auth;

import com.ecommerce.auth.dto.AuthDtos;
import com.ecommerce.auth.entity.AddressEntity;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "spring.datasource.url=jdbc:h2:mem:auth_test_db;MODE=MySQL;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=create-drop"
})
class AuthServiceIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void registerLoginRefreshProfileAndAddressFlowWorks() {
        var registerReq = new AuthDtos.RegisterRequest("Bharath Kumar", "bharath@shopsphere.dev", "secret123", "USER");
        ResponseEntity<AuthDtos.AuthResponse> regResp =
                restTemplate.postForEntity("/api/v1/auth/register", registerReq, AuthDtos.AuthResponse.class);

        assertThat(regResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(regResp.getBody().accessToken()).isNotBlank();
        assertThat(regResp.getBody().role()).isEqualTo("USER");

        // Login with BCrypt password check
        var loginResp = restTemplate.postForEntity(
                "/api/v1/auth/login",
                new AuthDtos.LoginRequest("bharath@shopsphere.dev", "secret123"),
                AuthDtos.AuthResponse.class);
        assertThat(loginResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        String jwt = loginResp.getBody().accessToken();

        // Call /api/v1/users/me directly with Bearer JWT
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(jwt);
        ResponseEntity<AuthDtos.UserProfileResponse> meResp = restTemplate.exchange(
                "/api/v1/users/me", HttpMethod.GET, new HttpEntity<>(headers), AuthDtos.UserProfileResponse.class);
        assertThat(meResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(meResp.getBody().email()).isEqualTo("bharath@shopsphere.dev");

        // Add shipping address
        var addrResp = restTemplate.exchange(
                "/api/v1/users/me/addresses",
                HttpMethod.POST,
                new HttpEntity<>(new AuthDtos.AddressRequest("MG Road 42", "Bengaluru", "KA", "560001"), headers),
                AddressEntity.class);
        assertThat(addrResp.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(addrResp.getBody().getCity()).isEqualTo("Bengaluru");

        // Refresh token rotation
        var refreshResp = restTemplate.postForEntity(
                "/api/v1/auth/refresh",
                new AuthDtos.RefreshRequest(loginResp.getBody().refreshToken()),
                AuthDtos.AuthResponse.class);
        assertThat(refreshResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(refreshResp.getBody().accessToken()).isNotBlank();
    }
}
