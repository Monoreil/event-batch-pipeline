package com.monoreil.eventpipeline.web;

import com.monoreil.eventpipeline.dto.TokenRequest;
import com.monoreil.eventpipeline.dto.TokenResponse;
import com.monoreil.eventpipeline.service.AuthService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/auth")
public class AuthController {

    private final AuthService authService;

    public AuthController(AuthService authService) {
        this.authService = authService;
    }

    @PostMapping("/token")
    public TokenResponse issueToken(@Valid @RequestBody TokenRequest request) {
        return authService.issueToken(request.clientId(), request.clientSecret());
    }
}
