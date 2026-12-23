package com.monoreil.eventpipeline.service;

import com.monoreil.eventpipeline.config.SecurityProperties;
import com.monoreil.eventpipeline.dto.TokenResponse;
import com.monoreil.eventpipeline.exception.UnauthorizedException;
import com.monoreil.eventpipeline.web.JwtTokenProvider;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.stereotype.Service;

@Service
public class AuthService {

    private final SecurityProperties securityProperties;
    private final JwtTokenProvider tokenProvider;

    public AuthService(SecurityProperties securityProperties, JwtTokenProvider tokenProvider) {
        this.securityProperties = securityProperties;
        this.tokenProvider = tokenProvider;
    }

    public TokenResponse issueToken(String clientId, String clientSecret) {
        boolean clientIdMatches = constantTimeEquals(securityProperties.client().clientId(), clientId);
        boolean clientSecretMatches = constantTimeEquals(securityProperties.client().clientSecret(), clientSecret);
        if (!clientIdMatches || !clientSecretMatches) {
            throw new UnauthorizedException("Invalid client credentials");
        }
        String token = tokenProvider.issueToken(clientId);
        return new TokenResponse(token, "Bearer", securityProperties.jwt().expiresInSeconds());
    }

    private boolean constantTimeEquals(String expected, String actual) {
        if (expected == null || actual == null) {
            return false;
        }
        return MessageDigest.isEqual(
                expected.getBytes(StandardCharsets.UTF_8),
                actual.getBytes(StandardCharsets.UTF_8));
    }
}
