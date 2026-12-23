package com.monoreil.eventpipeline.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monoreil.eventpipeline.config.SecurityProperties;
import com.monoreil.eventpipeline.dto.TokenResponse;
import com.monoreil.eventpipeline.exception.UnauthorizedException;
import com.monoreil.eventpipeline.web.JwtTokenProvider;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AuthServiceTest {

    private JwtTokenProvider tokenProvider;
    private AuthService authService;

    @BeforeEach
    void setUp() {
        SecurityProperties properties = new SecurityProperties(
                new SecurityProperties.Jwt("unit-test-secret-key-0123456789abcdef", 3600, "event-batch-pipeline"),
                new SecurityProperties.Client("test-client", "test-secret"));
        Clock clock = Clock.fixed(Instant.parse("2026-01-15T00:00:00Z"), ZoneOffset.UTC);
        tokenProvider = new JwtTokenProvider(properties, clock);
        authService = new AuthService(properties, tokenProvider);
    }

    @Test
    void issueToken_validCredentialsReturnsParseableJwt() {
        TokenResponse response = authService.issueToken("test-client", "test-secret");

        assertThat(response.tokenType()).isEqualTo("Bearer");
        assertThat(response.expiresInSeconds()).isEqualTo(3600);
        assertThat(tokenProvider.parseToken(response.accessToken()))
                .isPresent()
                .get()
                .extracting("subject")
                .isEqualTo("test-client");
    }

    @Test
    void issueToken_wrongSecretIsUnauthorized() {
        assertThatThrownBy(() -> authService.issueToken("test-client", "wrong"))
                .isInstanceOf(UnauthorizedException.class)
                .hasMessageContaining("Invalid client credentials");
    }

    @Test
    void issueToken_wrongClientIdIsUnauthorized() {
        assertThatThrownBy(() -> authService.issueToken("other-client", "test-secret"))
                .isInstanceOf(UnauthorizedException.class);
    }

    @Test
    void issueToken_nullCredentialsAreUnauthorized() {
        assertThatThrownBy(() -> authService.issueToken(null, null))
                .isInstanceOf(UnauthorizedException.class);
    }
}
