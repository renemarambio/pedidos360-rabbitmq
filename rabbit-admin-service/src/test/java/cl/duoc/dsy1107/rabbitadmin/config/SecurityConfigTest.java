package cl.duoc.dsy1107.rabbitadmin.config;

import cl.duoc.dsy1107.rabbitadmin.api.ClusterController;
import cl.duoc.dsy1107.rabbitadmin.dto.NodoInfo;
import cl.duoc.dsy1107.rabbitadmin.service.RabbitAdminService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Pruebas de seguridad JWT/OIDC en rabbit-admin-service con {@code pedidos360.security.enabled=true}.
 */
@WebMvcTest(ClusterController.class)
@Import(SecurityConfig.class)
@TestPropertySource(properties = {
        "pedidos360.security.enabled=true",
        "spring.security.oauth2.resourceserver.jwt.issuer-uri=https://issuer.test"
})
class SecurityConfigTest {

    @Autowired
    private MockMvc mvc;

    @MockBean
    private JwtDecoder jwtDecoder;

    @MockBean
    private RabbitAdminService adminService;

    @Test
    void clusterNodosSinToken_responde401Json() throws Exception {
        mvc.perform(get("/api/admin/cluster/nodos"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.status").value(401))
                .andExpect(jsonPath("$.error").value("Unauthorized"))
                .andExpect(jsonPath("$.message").value("Token ausente o inválido"));
    }

    @Test
    void clusterNodosConJwt_responde200() throws Exception {
        when(adminService.listarNodos()).thenReturn(List.of(new NodoInfo("rabbit@rabbit1", true, "disc")));

        mvc.perform(get("/api/admin/cluster/nodos").with(jwt()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].nombre").value("rabbit@rabbit1"));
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
