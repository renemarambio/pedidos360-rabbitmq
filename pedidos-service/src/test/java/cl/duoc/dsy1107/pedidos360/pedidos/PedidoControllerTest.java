package cl.duoc.dsy1107.pedidos360.pedidos;

import cl.duoc.dsy1107.pedidos360.config.SecurityConfig;
import cl.duoc.dsy1107.pedidos360.dominio.auditoria.AuditTimelineConsumer;
import cl.duoc.dsy1107.pedidos360.mensajeria.evento.PedidoEvento;
import cl.duoc.dsy1107.pedidos360.pedidos.api.PedidoController;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoEntity;
import cl.duoc.dsy1107.pedidos360.pedidos.service.PedidoNoEncontradoException;
import cl.duoc.dsy1107.pedidos360.pedidos.service.PedidoService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** Pruebas de la API de pedidos y sus validaciones (sin RabbitMQ). */
@WebMvcTest(PedidoController.class)
@Import(SecurityConfig.class)
class PedidoControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private PedidoService pedidoService;

    @MockBean
    private AuditTimelineConsumer auditTimelineConsumer;

    @Test
    void crearPedidoValido_responde201() throws Exception {
        when(pedidoService.crearPedido(any())).thenReturn(new PedidoEvento("evt-1", 5521L, "c@pedidos360.cl",
                BigDecimal.valueOf(25980), false, false, false,
                Map.of("idPedido", "PED-5521", "timestamp", "2026-10-16T13:30:00Z")));

        mockMvc.perform(post("/api/pedidos").contentType(MediaType.APPLICATION_JSON).content("""
                        {"idPedido":"PED-5521","productoId":"PROD-101","nombreProducto":"Burger Gourmet 360",
                         "precio":12990,"cantidad":2,"fecha":"2026-10-16T13:30:00Z"}"""))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.publicado").value(true))
                .andExpect(jsonPath("$.idPedido").value("PED-5521"))
                .andExpect(jsonPath("$.total").value(25980));
    }

    @Test
    void crearPedidoSinProductoNiPrecio_responde400ConDetalle() throws Exception {
        mockMvc.perform(post("/api/pedidos").contentType(MediaType.APPLICATION_JSON).content("""
                        {"cantidad":0}"""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errores.nombreProducto").exists())
                .andExpect(jsonPath("$.errores.precio").exists())
                .andExpect(jsonPath("$.errores.cantidad").exists());

        verify(pedidoService, never()).crearPedido(any());
    }

    @Test
    void listarPedidos_responde200() throws Exception {
        PedidoEntity p = crearEntidadEjemplo("PED-1111", "CREADO", 1);
        when(pedidoService.listarPedidos(null, true)).thenReturn(List.of(p));

        mockMvc.perform(get("/api/pedidos"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].idPedido").value("PED-1111"))
                .andExpect(jsonPath("$[0].estado").value("CREADO"));
    }

    @Test
    void obtenerPedidoPorId_responde200Y404SiNoExiste() throws Exception {
        PedidoEntity p = crearEntidadEjemplo("PED-2222", "ENTREGADO", 2);
        when(pedidoService.obtenerPorIdPedido("PED-2222")).thenReturn(p);
        when(pedidoService.obtenerPorIdPedido("PED-9999"))
                .thenThrow(new PedidoNoEncontradoException("PED-9999"));

        mockMvc.perform(get("/api/pedidos/PED-2222"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.idPedido").value("PED-2222"))
                .andExpect(jsonPath("$.estado").value("ENTREGADO"));

        mockMvc.perform(get("/api/pedidos/PED-9999"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.mensaje").exists());
    }

    @Test
    void actualizarPedido_responde200Y400ConDatosInvalidos() throws Exception {
        PedidoEntity actualizado = crearEntidadEjemplo("PED-3333", "EN_PREPARACION", 3);
        when(pedidoService.actualizarPedido(eq("PED-3333"), any())).thenReturn(actualizado);

        mockMvc.perform(put("/api/pedidos/PED-3333")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"cantidad":3,"estado":"EN_PREPARACION"}"""))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.idPedido").value("PED-3333"))
                .andExpect(jsonPath("$.cantidad").value(3))
                .andExpect(jsonPath("$.estado").value("EN_PREPARACION"));

        mockMvc.perform(put("/api/pedidos/PED-3333")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"cantidad":0}"""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errores.cantidad").exists());
    }

    @Test
    void eliminarPedido_responde204Y404SiNoExiste() throws Exception {
        doNothing().when(pedidoService).eliminarPedido("PED-4444");
        doThrow(new PedidoNoEncontradoException("PED-0000"))
                .when(pedidoService).eliminarPedido("PED-0000");

        mockMvc.perform(delete("/api/pedidos/PED-4444"))
                .andExpect(status().isNoContent());

        mockMvc.perform(delete("/api/pedidos/PED-0000"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));
    }

    @Test
    void obtenerTimeline_responde200ConHistorial() throws Exception {
        when(auditTimelineConsumer.obtenerTimelinePedido(5521L)).thenReturn(Map.of(
                "pedidoId", 5521L,
                "ultimoEstado", "OrderDelivered",
                "totalEventos", 2,
                "eventos", java.util.List.of(
                        Map.of("tipoEvento", "OrderCreated", "particion", 1),
                        Map.of("tipoEvento", "OrderDelivered", "particion", 1)
                )
        ));

        mockMvc.perform(get("/api/pedidos/5521/timeline"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.pedidoId").value(5521))
                .andExpect(jsonPath("$.ultimoEstado").value("OrderDelivered"))
                .andExpect(jsonPath("$.totalEventos").value(2))
                .andExpect(jsonPath("$.eventos[0].tipoEvento").value("OrderCreated"));
    }

    @Test
    void obtenerEstado_responde200ConDetalleCluster() throws Exception {
        mockMvc.perform(get("/api/status"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"))
                .andExpect(jsonPath("$.servicio").value("pedidos-service"))
                .andExpect(jsonPath("$.broker").value("RabbitMQ (2 nodos) + Apache Kafka (3 brokers + 3 ZooKeeper)"))
                .andExpect(jsonPath("$.streamingEventos").value("Apache Kafka 3 brokers, RF=3, min.insync.replicas=2"))
                .andExpect(jsonPath("$.topicosKafka.eventos").value("orders.events (3 particiones, RF=3)"))
                .andExpect(jsonPath("$.topicosKafka.auditoria").value("audit.timeline (3 particiones, RF=3)"))
                .andExpect(jsonPath("$.topicosKafka.dlt").value("orders.events.DLT (Dead Letter Topic, 3 particiones, RF=3)"))
                .andExpect(jsonPath("$.consumerGroups[0]").value("pedidos360-audit-group"))
                .andExpect(jsonPath("$.consumerGroups[1]").value("pedidos360-metricas-group"))
                .andExpect(jsonPath("$.consumerGroups[2]").value("pedidos360-timeline-group"))
                .andExpect(jsonPath("$.consumerGroups[3]").value("pedidos360-audit-group-dlt"));
    }

    private static PedidoEntity crearEntidadEjemplo(String idPedido, String estado, int cantidad) {
        PedidoEntity entity = new PedidoEntity();
        entity.setId(1L);
        entity.setIdPedido(idPedido);
        entity.setProductoId("PROD-101");
        entity.setNombreProducto("Burger Gourmet 360");
        entity.setCantidad(cantidad);
        entity.setPrecioUnitario(BigDecimal.valueOf(12990));
        entity.setTotal(BigDecimal.valueOf(12990L * cantidad));
        entity.setEstado(estado);
        entity.setUsuario("anonimo");
        return entity;
    }
}
