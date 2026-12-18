package com.ecommerce.auth.controller;

import com.ecommerce.auth.dto.AuthDtos;
import com.ecommerce.auth.entity.AddressEntity;
import com.ecommerce.auth.security.JwtService;
import com.ecommerce.auth.service.AuthService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/api/v1/users")
@RequiredArgsConstructor
public class UserController {

    private final AuthService authService;
    private final JwtService jwtService;

    @GetMapping("/me")
    public ResponseEntity<AuthDtos.UserProfileResponse> getMe(
            @RequestHeader(value = "X-User-Id", required = false) String userIdHeader,
            @RequestHeader(value = "Authorization", required = false) String authHeader) {
        String userId = resolveUserId(userIdHeader, authHeader);
        return ResponseEntity.ok(authService.getProfile(userId));
    }

    @PatchMapping("/me")
    public ResponseEntity<AuthDtos.UserProfileResponse> updateMe(
            @RequestHeader(value = "X-User-Id", required = false) String userIdHeader,
            @RequestHeader(value = "Authorization", required = false) String authHeader,
            @RequestBody AuthDtos.UpdateProfileRequest request) {
        String userId = resolveUserId(userIdHeader, authHeader);
        return ResponseEntity.ok(authService.updateProfile(userId, request));
    }

    @PostMapping("/me/addresses")
    public ResponseEntity<AddressEntity> addAddress(
            @RequestHeader(value = "X-User-Id", required = false) String userIdHeader,
            @RequestHeader(value = "Authorization", required = false) String authHeader,
            @Valid @RequestBody AuthDtos.AddressRequest request) {
        String userId = resolveUserId(userIdHeader, authHeader);
        return ResponseEntity.status(HttpStatus.CREATED).body(authService.addAddress(userId, request));
    }

    @GetMapping("/me/addresses")
    public ResponseEntity<List<AddressEntity>> getAddresses(
            @RequestHeader(value = "X-User-Id", required = false) String userIdHeader,
            @RequestHeader(value = "Authorization", required = false) String authHeader) {
        String userId = resolveUserId(userIdHeader, authHeader);
        return ResponseEntity.ok(authService.getAddresses(userId));
    }

    private String resolveUserId(String userIdHeader, String authHeader) {
        if (userIdHeader != null && !userIdHeader.isBlank()) {
            return userIdHeader;
        }
        if (authHeader != null && authHeader.startsWith("Bearer ")) {
            return jwtService.parseClaims(authHeader.substring(7)).getSubject();
        }
        throw new ResponseStatusException(HttpStatus.UNAUTHORIZED, "Missing JWT Bearer token");
    }
}
