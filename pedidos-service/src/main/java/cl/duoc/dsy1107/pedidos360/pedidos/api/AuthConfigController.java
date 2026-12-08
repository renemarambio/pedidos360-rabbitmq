package cl.duoc.dsy1107.pedidos360.pedidos.api;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.util.StringUtils;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Endpoints de configuración pública OIDC para el frontend ({@code GET /api/config/frontend})
 * e inspección de claims del usuario autenticado ({@code GET /api/me}).
 */
@RestController
@RequestMapping("/api")
public class AuthConfigController {

    private final boolean securityEnabled;
    private final String issuerUri;
    private final String authority;
    private final String clientId;
    private final String scope;
    private final String redirectUri;
    private final String postLogoutRedirectUri;
    private final String logoutUrl;
    private final String apiBaseUrl;

    public AuthConfigController(
            @Value("${pedidos360.security.enabled:false}") boolean securityEnabled,
            @Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri:}") String issuerUri,
            @Value("${pedidos360.security.oidc.authority:}") String authority,
            @Value("${pedidos360.security.oidc.client-id:}") String clientId,
            @Value("${pedidos360.security.oidc.scope:openid profile email}") String scope,
            @Value("${pedidos360.security.oidc.redirect-uri:}") String redirectUri,
            @Value("${pedidos360.security.oidc.post-logout-redirect-uri:}") String postLogoutRedirectUri,
            @Value("${pedidos360.security.oidc.logout-url:}") String logoutUrl,
            @Value("${pedidos360.security.oidc.api-base-url:}") String apiBaseUrl) {
        this.securityEnabled = securityEnabled;
        this.issuerUri = issuerUri;
        this.authority = authority;
        this.clientId = clientId;
        this.scope = scope;
        this.redirectUri = redirectUri;
        this.postLogoutRedirectUri = postLogoutRedirectUri;
        this.logoutUrl = logoutUrl;
        this.apiBaseUrl = apiBaseUrl;
    }

    /**
     * Expone la configuración OIDC para que el frontend SPA inicialice {@code oidc-client-ts}.
     */
    @GetMapping("/config/frontend")
    public ResponseEntity<Map<String, Object>> obtenerConfigFrontend(HttpServletRequest request) {
        String origenActual = ServletUriComponentsBuilder.fromRequestUri(request)
                .replacePath("/")
                .replaceQuery(null)
                .build()
                .toUriString();

        String resolvedAuthority = StringUtils.hasText(authority) ? authority.trim() : safeTrim(issuerUri);
        String resolvedScope = StringUtils.hasText(scope) ? scope.trim() : "openid profile email";
        String resolvedRedirectUri = StringUtils.hasText(redirectUri) ? redirectUri.trim() : origenActual;
        String resolvedPostLogoutRedirectUri = StringUtils.hasText(postLogoutRedirectUri)
                ? postLogoutRedirectUri.trim()
                : resolvedRedirectUri;

        Map<String, Object> config = new LinkedHashMap<>();
        config.put("authority", resolvedAuthority);
        config.put("clientId", safeTrim(clientId));
        config.put("scope", resolvedScope);
        config.put("redirectUri", resolvedRedirectUri);
        config.put("postLogoutRedirectUri", resolvedPostLogoutRedirectUri);
        config.put("logoutUrl", safeTrim(logoutUrl));
        config.put("apiBaseUrl", safeTrim(apiBaseUrl));
        config.put("securityEnabled", securityEnabled);
        return ResponseEntity.ok(config);
    }

    /**
     * Devuelve los claims principales del token JWT validado por Spring Security.
     */
    @GetMapping("/me")
    public ResponseEntity<Map<String, Object>> obtenerPerfil(@AuthenticationPrincipal Jwt jwt) {
        Map<String, Object> perfil = new LinkedHashMap<>();
        if (jwt == null) {
            perfil.put("authenticated", false);
            perfil.put("securityEnabled", securityEnabled);
            perfil.put("usuario", "anonimo");
            return ResponseEntity.ok(perfil);
        }

        String email = jwt.getClaimAsString("email");
        String username = firstNonBlank(
                jwt.getClaimAsString("preferred_username"),
                jwt.getClaimAsString("cognito:username"),
                jwt.getClaimAsString("username"),
                email,
                jwt.getSubject());

        Object scopeClaim = jwt.getClaim("scope") != null ? jwt.getClaim("scope") : jwt.getClaim("scp");

        perfil.put("authenticated", true);
        perfil.put("sub", jwt.getSubject());
        perfil.put("email", email);
        perfil.put("username", username);
        perfil.put("iss", jwt.getIssuer() != null ? jwt.getIssuer().toString() : jwt.getClaimAsString("iss"));
        perfil.put("exp", jwt.getExpiresAt() != null ? jwt.getExpiresAt().toString() : null);
        perfil.put("scope", scopeClaim);
        perfil.put("aud", jwt.getAudience());
        perfil.put("client_id", jwt.getClaimAsString("client_id"));
        return ResponseEntity.ok(perfil);
    }

    private static String safeTrim(String value) {
        return value == null ? "" : value.trim();
    }

    private static String firstNonBlank(String... candidates) {
        for (String c : candidates) {
            if (StringUtils.hasText(c)) {
                return c;
            }
        }
        return null;
    }
}
