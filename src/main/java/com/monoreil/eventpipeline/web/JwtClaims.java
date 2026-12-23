package com.monoreil.eventpipeline.web;

import java.time.Instant;

public record JwtClaims(String subject, Instant issuedAt, Instant expiresAt) {
}
