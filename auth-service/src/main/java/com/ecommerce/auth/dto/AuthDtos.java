package com.ecommerce.auth.dto;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public final class AuthDtos {

    private AuthDtos() {
    }

    public record RegisterRequest(
            @NotBlank(message = "fullName is required")
            String fullName,
            @NotBlank @Email(message = "valid email is required")
            String email,
            @NotBlank @Size(min = 6, message = "password must be at least 6 characters")
            String password,
            String role
    ) {
    }

    public record LoginRequest(
            @NotBlank @Email String email,
            @NotBlank String password
    ) {
    }

    public record RefreshRequest(@NotBlank String refreshToken) {
    }

    public record AuthResponse(
            String accessToken,
            String refreshToken,
            String tokenType,
            String userId,
            String email,
            String fullName,
            String role
    ) {
    }

    public record UpdateProfileRequest(String fullName, String phone) {
    }

    public record AddressRequest(
            @NotBlank String street,
            @NotBlank String city,
            @NotBlank String state,
            @NotBlank String postalCode
    ) {
    }

    public record UserProfileResponse(
            String userId,
            String email,
            String fullName,
            String phone,
            String role
    ) {
    }
}
