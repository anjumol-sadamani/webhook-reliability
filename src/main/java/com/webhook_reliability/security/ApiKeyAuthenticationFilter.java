package com.webhook_reliability.security;

import com.webhook_reliability.common.repository.TenantRepository;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

/**
 * Authenticates a request from its X-API-Key header. A valid key resolves to a
 * {@link TenantPrincipal} placed in the SecurityContext; a missing or unknown key
 * leaves the request unauthenticated so the security chain answers 401.
 *
 * Deliberately not a @Component: it is registered only inside the security filter chain.
 */
public class ApiKeyAuthenticationFilter extends OncePerRequestFilter {

    public static final String HEADER = "X-API-Key";

    private final TenantRepository tenantRepository;

    public ApiKeyAuthenticationFilter(TenantRepository tenantRepository) {
        this.tenantRepository = tenantRepository;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String apiKey = request.getHeader(HEADER);
        if (apiKey != null && !apiKey.isBlank()) {
            tenantRepository.findIdByApiKeyHash(ApiKeys.hash(apiKey.trim())).ifPresent(tenantId -> {
                SecurityContext context = SecurityContextHolder.createEmptyContext();
                context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(
                    new TenantPrincipal(tenantId), null, List.of(new SimpleGrantedAuthority("ROLE_TENANT"))));
                SecurityContextHolder.setContext(context);
            });
        }
        chain.doFilter(request, response);
    }
}
