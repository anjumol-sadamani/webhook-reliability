package com.webhook_reliability.ingestion.controller;

import com.webhook_reliability.common.entity.Tenant;
import com.webhook_reliability.ingestion.dto.CreateTenantRequest;
import com.webhook_reliability.ingestion.dto.CreateTenantResponse;
import com.webhook_reliability.ingestion.service.TenantService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;

@RestController
@RequestMapping("/api/v1/tenants")
public class TenantController {

    private final TenantService tenantService;

    public TenantController(TenantService tenantService) {
        this.tenantService = tenantService;
    }

    @PostMapping("/register")
    public ResponseEntity<CreateTenantResponse> register(
            @Valid @RequestBody CreateTenantRequest request,
            HttpServletRequest httpRequest) {
        TenantService.RegisteredTenant registered = tenantService.create(request);
        Tenant tenant = registered.tenant();

        String baseUrl = getBaseUrl(httpRequest);
        String ingestionUrl = baseUrl + "/api/v1/events/" + tenant.id();

        CreateTenantResponse response = new CreateTenantResponse(tenant.id(), ingestionUrl, registered.apiKey());
        return ResponseEntity
            .created(URI.create("/api/v1/tenants/" + tenant.id()))
            .body(response);
    }

    private String getBaseUrl(HttpServletRequest request) {
        String scheme = request.getScheme();
        String host = request.getServerName();
        int port = request.getServerPort();

        if ((scheme.equals("http") && port == 80) || (scheme.equals("https") && port == 443)) {
            return scheme + "://" + host;
        }
        return scheme + "://" + host + ":" + port;
    }
}