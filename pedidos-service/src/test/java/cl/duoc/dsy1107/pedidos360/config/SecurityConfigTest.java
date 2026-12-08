package cl.duoc.dsy1107.pedidos360.config;

import cl.duoc.dsy1107.pedidos360.dominio.auditoria.AuditTimelineConsumer;
import cl.duoc.dsy1107.pedidos360.pedidos.api.AuthConfigController;
import cl.duoc.dsy1107.pedidos360.pedidos.api.PedidoController;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoEntity;
import cl.duoc.dsy1107.pedidos360.pedidos.service.PedidoService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.core.OAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Pruebas de seguridad JWT/OIDC con {@code pedidos360.security.enabled=true}.
 */
@WebMvcTest({PedidoController.class, AuthConfigController.class})
@Import(SecurityConfig.class)
@TestPropertySource(properties = {
        "pedidos360.security.enabled=true",
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.test",
        "pedidos360.security.oidc.audience=test-client",
        "pedidos360.security.oidc.client-id=test-client",
        "pedidos360.security.oidc.api-base-url=https://apim.test"
})
class SecurityConfigTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private JwtDecoder jwtDecoder;

    @MockBean
    private PedidoService pedidoService;

    @MockBean
    private AuditTimelineConsumer auditTimelineConsumer;

    @Test
    void pedidosSinToken_responde401Json() throws Exception {
        mockMvc.perform(get("/api/pedidos"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.error").value("Unauthorized"))
                .andExpect(jsonPath("$.message").value("Token ausente o inválido"));
    }

    @Test
    void pedidosConJwt_responde200YFiltraPorUsuario() throws Exception {
        PedidoEntity entidad = new PedidoEntity();
        entidad.setIdPedido("PED-1001");
        entidad.setNombreProducto("Burger 360");
        entidad.setCantidad(1);
        entidad.setPrecioUnitario(BigDecimal.valueOf(12990));
        entidad.setTotal(BigDecimal.valueOf(12990));
        entidad.setEstado("CREADO");
        entidad.setUsuario("ana@duoc.cl");

        when(pedidoService.listarPedidos("ana@duoc.cl", false)).thenReturn(List.of(entidad));

        mockMvc.perform(get("/api/pedidos")
                        .with(jwt().jwt(builder -> builder
                                .subject("sub-123")
                                .claim("email", "ana@duoc.cl"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].idPedido").value("PED-1001"))
                .andExpect(jsonPath("$[0].usuario").value("ana@duoc.cl"));

        verify(pedidoService).listarPedidos("ana@duoc.cl", false);
    }

    @Test
    void statusSinToken_responde200() throws Exception {
        mockMvc.perform(get("/api/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void configFrontendSinToken_responde200() throws Exception {
        mockMvc.perform(get("/api/config/frontend"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.securityEnabled").value(true))
                .andExpect(jsonPath("$.authority").value("https://issuer.test"))
                .andExpect(jsonPath("$.clientId").value("test-client"))
                .andExpect(jsonPath("$.apiBaseUrl").value("https://apim.test"))
                .andExpect(jsonPath("$.scope").value("openid profile email"));
    }

    @Test
    void meSinToken_responde401YConJwtResponde200() throws Exception {
        mockMvc.perform(get("/api/me"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401));

        mockMvc.perform(get("/api/me")
                        .with(jwt().jwt(builder -> builder
                                .subject("sub-abc")
                                .issuer("https://issuer.test")
                                .claim("email", "carlos@duoc.cl")
                                .claim("client_id", "test-client")
                                .claim("scope", "openid profile email"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.authenticated").value(true))
                .andExpect(jsonPath("$.sub").value("sub-abc"))
                .andExpect(jsonPath("$.email").value("carlos@duoc.cl"))
                .andExpect(jsonPath("$.client_id").value("test-client"));
    }

    @Test
    void validadorAudiencia_aceptaAudOClientIdYRechazaOtro() {
        OAuth2TokenValidator<Jwt> validator =
                SecurityConfig.construirValidadorJwt("https://issuer.test", "mi-cliente-id");

        Jwt conAud = new Jwt("t1", Instant.now().minusSeconds(5), Instant.now().plusSeconds(300),
                Map.of("alg", "RS256"),
                Map.of("iss", "https://issuer.test", "sub", "u1", "aud", List.of("mi-cliente-id")));
        assertFalse(validator.validate(conAud).hasErrors());

        Jwt conClientIdCognito = new Jwt("t2", Instant.now().minusSeconds(5), Instant.now().plusSeconds(300),
                Map.of("alg", "RS256"),
                Map.of("iss", "https://issuer.test", "sub", "u1", "client_id", "mi-cliente-id"));
        assertFalse(validator.validate(conClientIdCognito).hasErrors());

        Jwt conAudInvalida = new Jwt("t3", Instant.now().minusSeconds(5), Instant.now().plusSeconds(300),
                Map.of("alg", "RS256"),
                Map.of("iss", "https://issuer.test", "sub", "u1", "aud", List.of("otra-app")));
        assertTrue(validator.validate(conAudInvalida).hasErrors());
    }

    @Test
    @SuppressWarnings("unchecked")
    void securityEnabledSinIssuerUri_fallaConMensajeClaro() {
        ObjectProvider<com.fasterxml.jackson.databind.ObjectMapper> mapperProvider = mock(ObjectProvider.class);
        SecurityConfig config = new SecurityConfig(true, "*", "", "", mapperProvider);

        IllegalStateException ex = assertThrows(IllegalStateException.class, config::jwtDecoder);
        assertTrue(ex.getMessage().contains("OIDC_ISSUER_URI"));
    }
}
