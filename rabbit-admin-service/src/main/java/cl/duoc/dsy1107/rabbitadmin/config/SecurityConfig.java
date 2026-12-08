package cl.duoc.dsy1107.rabbitadmin.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtDecoders;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.AccessDeniedHandler;
import org.springframework.util.StringUtils;
import org.springframework.web.cors.CorsConfiguration;
import org.springframework.web.cors.CorsConfigurationSource;
import org.springframework.web.cors.UrlBasedCorsConfigurationSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuración de seguridad OAuth 2.0 / OIDC (Resource Server JWT) y CORS para rabbit-admin-service.
 * Controlada por {@code pedidos360.security.enabled} ({@code SECURITY_ENABLED}, false por defecto).
 */
@Configuration
@EnableWebSecurity
public class SecurityConfig {

    private final boolean securityEnabled;
    private final String allowedOrigins;
    private final String issuerUri;
    private final String audience;
    private final ObjectMapper objectMapper;

    public SecurityConfig(
            @Value("${pedidos360.security.enabled:false}") boolean securityEnabled,
            @Value("${pedidos360.security.cors.allowed-origins:*}") String allowedOrigins,
            @Value("${spring.security.oauth2.resourceserver.jwt.issuer-uri:}") String issuerUri,
            @Value("${pedidos360.security.oidc.audience:}") String audience,
            ObjectProvider<ObjectMapper> objectMapperProvider) {
        this.securityEnabled = securityEnabled;
        this.allowedOrigins = allowedOrigins;
        this.issuerUri = issuerUri;
        this.audience = audience;
        this.objectMapper = objectMapperProvider.getIfAvailable(ObjectMapper::new);
    }

    @Bean
    public SecurityFilterChain securityFilterChain(
            HttpSecurity http,
            ObjectProvider<JwtDecoder> jwtDecoderProvider) throws Exception {

        http
                .csrf(AbstractHttpConfigurer::disable)
                .cors(Customizer.withDefaults())
                .sessionManagement(sm -> sm.sessionCreationPolicy(SessionCreationPolicy.STATELESS));

        if (!securityEnabled) {
            http.authorizeHttpRequests(auth -> auth.anyRequest().permitAll());
            return http.build();
        }

        JwtDecoder jwtDecoder = jwtDecoderProvider.getIfAvailable();
        if (jwtDecoder == null) {
            throw new IllegalStateException(
                    "SECURITY_ENABLED=true requiere configurar OIDC_ISSUER_URI (spring.security.oauth2.resourceserver.jwt.issuer-uri)");
        }

        AuthenticationEntryPoint unauthorizedHandler = (request, response, authException) ->
                escribirErrorJson(response, HttpServletResponse.SC_UNAUTHORIZED, "Unauthorized", "Token ausente o inválido");

        AccessDeniedHandler forbiddenHandler = (request, response, accessDeniedException) ->
                escribirErrorJson(response, HttpServletResponse.SC_FORBIDDEN, "Forbidden", "Acceso denegado");

        http
                .exceptionHandling(ex -> ex
                        .authenticationEntryPoint(unauthorizedHandler)
                        .accessDeniedHandler(forbiddenHandler))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers(HttpMethod.OPTIONS, "/**").permitAll()
                        .requestMatchers(
                                "/",
                                "/index.html",
                                "/css/**",
                                "/js/**",
                                "/*.js",
                                "/*.css",
                                "/favicon.ico",
                                "/api/status",
                                "/api/config/frontend",
                                "/actuator/health",
                                "/swagger-ui.html",
                                "/swagger-ui/**",
                                "/v3/api-docs/**"
                        ).permitAll()
                        .requestMatchers("/api/**").authenticated()
                        .anyRequest().authenticated())
                .oauth2ResourceServer(oauth2 -> oauth2
                        .authenticationEntryPoint(unauthorizedHandler)
                        .accessDeniedHandler(forbiddenHandler)
                        .jwt(jwt -> jwt.decoder(jwtDecoder)));

        return http.build();
    }

    @Bean
    @ConditionalOnProperty(name = "pedidos360.security.enabled", havingValue = "true")
    @ConditionalOnMissingBean(JwtDecoder.class)
    public JwtDecoder jwtDecoder() {
        if (!StringUtils.hasText(issuerUri)) {
            throw new IllegalStateException(
                    "SECURITY_ENABLED=true requiere configurar OIDC_ISSUER_URI (spring.security.oauth2.resourceserver.jwt.issuer-uri)");
        }
        String issuerLimpio = issuerUri.trim();
        NimbusJwtDecoder decoder = JwtDecoders.fromIssuerLocation(issuerLimpio);
        decoder.setJwtValidator(construirValidadorJwt(issuerLimpio, audience));
        return decoder;
    }

    /**
     * Construye el validador de firma/expiración/issuer y, si se definió {@code OIDC_AUDIENCE},
     * verifica que {@code aud} contenga la audiencia o que {@code client_id} sea igual (AWS Cognito).
     */
    public static OAuth2TokenValidator<Jwt> construirValidadorJwt(String issuerUri, String expectedAudience) {
        OAuth2TokenValidator<Jwt> defaultWithIssuer = JwtValidators.createDefaultWithIssuer(issuerUri);
        if (!StringUtils.hasText(expectedAudience)) {
            return defaultWithIssuer;
        }
        String audienciaObjetivo = expectedAudience.trim();
        OAuth2TokenValidator<Jwt> audienceValidator = jwt -> {
            List<String> aud = jwt.getAudience();
            String clientId = jwt.getClaimAsString("client_id");
            if ((aud != null && aud.contains(audienciaObjetivo)) || audienciaObjetivo.equals(clientId)) {
                return OAuth2TokenValidatorResult.success();
            }
            return OAuth2TokenValidatorResult.failure(new OAuth2Error(
                    "invalid_token",
                    "El token no posee la audiencia ni el client_id requerido",
                    null));
        };
        return new DelegatingOAuth2TokenValidator<>(defaultWithIssuer, audienceValidator);
    }

    @Bean
    public CorsConfigurationSource corsConfigurationSource() {
        CorsConfiguration config = new CorsConfiguration();
        List<String> origenes = Arrays.stream((allowedOrigins == null ? "*" : allowedOrigins).split(","))
                .map(String::trim)
                .filter(StringUtils::hasText)
                .toList();
        if (origenes.isEmpty() || origenes.contains("*")) {
            config.setAllowedOriginPatterns(List.of("*"));
        } else {
            config.setAllowedOriginPatterns(origenes);
        }
        config.setAllowedMethods(List.of("GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"));
        config.setAllowedHeaders(List.of("*"));
        config.setExposedHeaders(List.of("Location", "Authorization"));

        UrlBasedCorsConfigurationSource source = new UrlBasedCorsConfigurationSource();
        source.registerCorsConfiguration("/**", config);
        return source;
    }

    private void escribirErrorJson(HttpServletResponse response, int status, String error, String message)
            throws IOException {
        response.setStatus(status);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("status", status);
        body.put("error", error);
        body.put("message", message);
        objectMapper.writeValue(response.getWriter(), body);
    }
}
