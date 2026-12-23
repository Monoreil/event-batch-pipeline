package com.monoreil.eventpipeline.web;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.monoreil.eventpipeline.config.SecurityProperties;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class JwtTokenProviderTest {

    private static final String SECRET = "unit-test-secret-key-0123456789abcdef";

    private SecurityProperties properties(String secret, long expiresInSeconds, String issuer) {
        return new SecurityProperties(
                new SecurityProperties.Jwt(secret, expiresInSeconds, issuer),
                new SecurityProperties.Client("c", "s"));
    }

    private JwtTokenProvider providerAt(AtomicReference<Instant> instant, String issuer) {
        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return instant.get();
            }
        };
        return new JwtTokenProvider(properties(SECRET, 3600, issuer), clock);
    }

    @Test
    void issueAndParse_returnsClaims() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-15T00:00:00Z"));
        JwtTokenProvider provider = providerAt(now, "issuer-a");

        String token = provider.issueToken("test-client");

        JwtClaims claims = provider.parseToken(token).orElseThrow();
        assertThat(claims.subject()).isEqualTo("test-client");
        assertThat(claims.issuedAt()).isEqualTo(Instant.parse("2026-01-15T00:00:00Z"));
        assertThat(claims.expiresAt()).isEqualTo(Instant.parse("2026-01-15T01:00:00Z"));
    }

    @Test
    void parseToken_expiredTokenIsEmpty() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-15T00:00:00Z"));
        JwtTokenProvider provider = providerAt(now, "issuer-a");
        String token = provider.issueToken("test-client");

        now.set(now.get().plus(Duration.ofHours(2)));

        assertThat(provider.parseToken(token)).isEmpty();
    }

    @Test
    void parseToken_tamperedTokenIsEmpty() {
        JwtTokenProvider provider = providerAt(new AtomicReference<>(Instant.parse("2026-01-15T00:00:00Z")), "issuer-a");
        String token = provider.issueToken("test-client");

        assertThat(provider.parseToken(token + "x")).isEmpty();
        assertThat(provider.parseToken("not-a-jwt")).isEmpty();
        assertThat(provider.parseToken(null)).isEmpty();
        assertThat(provider.parseToken("  ")).isEmpty();
    }

    @Test
    void parseToken_tokenSignedWithOtherSecretOrIssuerIsEmpty() {
        AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-01-15T00:00:00Z"));
        JwtTokenProvider issuerA = providerAt(now, "issuer-a");
        JwtTokenProvider issuerB = providerAt(now, "issuer-b");
        Clock clock = Clock.fixed(now.get(), ZoneOffset.UTC);
        JwtTokenProvider otherSecret = new JwtTokenProvider(properties("another-secret-key-0123456789abcdefgh", 3600, "issuer-a"), clock);

        String issuerAToken = issuerA.issueToken("test-client");

        assertThat(issuerB.parseToken(issuerAToken)).isEmpty();
        assertThat(otherSecret.parseToken(issuerAToken)).isEmpty();
    }

    @Test
    void constructor_rejectsShortOrNullSecret() {
        Clock clock = Clock.systemUTC();
        assertThatThrownBy(() -> new JwtTokenProvider(properties("too-short", 3600, "issuer"), clock))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("32 bytes");
        assertThatThrownBy(() -> new JwtTokenProvider(properties(null, 3600, "issuer"), clock))
                .isInstanceOf(IllegalStateException.class);
    }
}
