package com.ecommerce.auth.service;

import com.ecommerce.auth.dto.AuthDtos;
import com.ecommerce.auth.entity.AddressEntity;
import com.ecommerce.auth.entity.RefreshTokenEntity;
import com.ecommerce.auth.entity.UserEntity;
import com.ecommerce.auth.repository.AddressRepository;
import com.ecommerce.auth.repository.RefreshTokenRepository;
import com.ecommerce.auth.repository.UserRepository;
import com.ecommerce.auth.security.JwtService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class AuthService {

    private final UserRepository userRepository;
    private final RefreshTokenRepository refreshTokenRepository;
    private final AddressRepository addressRepository;
    private final PasswordEncoder passwordEncoder;
    private final JwtService jwtService;

    @Value("${app.jwt.refresh-expiration-ms}")
    private long refreshExpirationMs;

    @Transactional
    public AuthDtos.AuthResponse register(AuthDtos.RegisterRequest request) {
        if (userRepository.existsByEmail(request.email())) {
            throw new IllegalArgumentException("Email already registered: " + request.email());
        }

        String role = (request.role() != null && request.role().equalsIgnoreCase("ADMIN"))
                ? "ADMIN"
                : "USER";
        String userId = "USR-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();

        UserEntity saved = userRepository.save(UserEntity.builder()
                .userId(userId)
                .email(request.email().toLowerCase())
                .fullName(request.fullName())
                .passwordHash(passwordEncoder.encode(request.password()))
                .role(role)
                .createdAt(Instant.now())
                .build());

        return issueTokens(saved);
    }

    @Transactional
    public AuthDtos.AuthResponse login(AuthDtos.LoginRequest request) {
        UserEntity user = userRepository.findByEmail(request.email().toLowerCase())
                .orElseThrow(() -> new IllegalArgumentException("Invalid email or password"));

        if (!passwordEncoder.matches(request.password(), user.getPasswordHash())) {
            throw new IllegalArgumentException("Invalid email or password");
        }

        return issueTokens(user);
    }

    @Transactional
    public AuthDtos.AuthResponse refresh(String refreshToken) {
        RefreshTokenEntity stored = refreshTokenRepository.findByToken(refreshToken)
                .orElseThrow(() -> new IllegalArgumentException("Invalid refresh token"));

        if (stored.isRevoked() || stored.getExpiresAt().isBefore(Instant.now())) {
            throw new IllegalArgumentException("Refresh token expired or revoked");
        }

        UserEntity user = userRepository.findByUserId(stored.getUserId())
                .orElseThrow(() -> new NoSuchElementException("User not found"));

        stored.setRevoked(true);
        refreshTokenRepository.save(stored);
        return issueTokens(user);
    }

    @Transactional
    public void logout(String refreshToken) {
        refreshTokenRepository.findByToken(refreshToken).ifPresent(token -> {
            token.setRevoked(true);
            refreshTokenRepository.save(token);
        });
    }

    public AuthDtos.UserProfileResponse getProfile(String userId) {
        UserEntity user = userRepository.findByUserId(userId)
                .orElseThrow(() -> new NoSuchElementException("User not found: " + userId));
        return new AuthDtos.UserProfileResponse(
                user.getUserId(), user.getEmail(), user.getFullName(), user.getPhone(), user.getRole());
    }

    @Transactional
    public AuthDtos.UserProfileResponse updateProfile(String userId, AuthDtos.UpdateProfileRequest request) {
        UserEntity user = userRepository.findByUserId(userId)
                .orElseThrow(() -> new NoSuchElementException("User not found: " + userId));
        if (request.fullName() != null && !request.fullName().isBlank()) {
            user.setFullName(request.fullName());
        }
        if (request.phone() != null) {
            user.setPhone(request.phone());
        }
        UserEntity saved = userRepository.save(user);
        return new AuthDtos.UserProfileResponse(
                saved.getUserId(), saved.getEmail(), saved.getFullName(), saved.getPhone(), saved.getRole());
    }

    @Transactional
    public AddressEntity addAddress(String userId, AuthDtos.AddressRequest request) {
        return addressRepository.save(AddressEntity.builder()
                .userId(userId)
                .street(request.street())
                .city(request.city())
                .state(request.state())
                .postalCode(request.postalCode())
                .build());
    }

    public List<AddressEntity> getAddresses(String userId) {
        return addressRepository.findByUserId(userId);
    }

    private AuthDtos.AuthResponse issueTokens(UserEntity user) {
        String accessToken = jwtService.generateAccessToken(user.getUserId(), user.getEmail(), user.getRole());
        String refreshToken = "RT-" + UUID.randomUUID();

        refreshTokenRepository.save(RefreshTokenEntity.builder()
                .token(refreshToken)
                .userId(user.getUserId())
                .expiresAt(Instant.now().plusMillis(refreshExpirationMs))
                .revoked(false)
                .build());

        return new AuthDtos.AuthResponse(
                accessToken,
                refreshToken,
                "Bearer",
                user.getUserId(),
                user.getEmail(),
                user.getFullName(),
                user.getRole()
        );
    }
}
