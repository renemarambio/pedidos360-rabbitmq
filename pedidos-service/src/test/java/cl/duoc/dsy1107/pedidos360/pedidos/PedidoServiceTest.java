package cl.duoc.dsy1107.pedidos360.pedidos;

import cl.duoc.dsy1107.pedidos360.mensajeria.evento.PedidoEvento;
import cl.duoc.dsy1107.pedidos360.mensajeria.evento.PedidoEventoDTO;
import cl.duoc.dsy1107.pedidos360.mensajeria.publicacion.KafkaPedidoEventPublisher;
import cl.duoc.dsy1107.pedidos360.mensajeria.publicacion.PedidoEventPublisher;
import cl.duoc.dsy1107.pedidos360.pedidos.api.dto.CrearPedidoRequest;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoEntity;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoRepository;
import cl.duoc.dsy1107.pedidos360.pedidos.service.PedidoService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Pruebas unitarias de PedidoService verificando persistencia en BD antes de publicar en Kafka y RabbitMQ.
 */
@ExtendWith(MockitoExtension.class)
class PedidoServiceTest {

    @Mock
    private PedidoEventPublisher rabbitPublisher;

    @Mock
    private KafkaPedidoEventPublisher kafkaPublisher;

    @Mock
    private PedidoRepository pedidoRepository;

    private PedidoService pedidoService;

    @BeforeEach
    void setUp() {
        pedidoService = new PedidoService(rabbitPublisher, kafkaPublisher, pedidoRepository);
    }

    @Test
    void crearPedido_guardaEnBdYPublicaEnKafkaYRabbitMq() {
        when(pedidoRepository.findByIdPedido("PED-4200")).thenReturn(Optional.empty());
        when(pedidoRepository.save(any(PedidoEntity.class))).thenAnswer(inv -> inv.getArgument(0));
        when(kafkaPublisher.publicarEventoPedido(any(PedidoEventoDTO.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        CrearPedidoRequest request = new CrearPedidoRequest(
                "PED-4200", "PROD-102", "Pizza Napolitana",
                BigDecimal.valueOf(14500), 2, "2026-12-08T10:00:00Z",
                false, false, false);

        PedidoEvento evento = pedidoService.crearPedido(request);

        assertNotNull(evento);
        assertEquals(4200L, evento.pedidoId());

        ArgumentCaptor<PedidoEntity> entidadCaptor = ArgumentCaptor.forClass(PedidoEntity.class);
        InOrder orden = inOrder(pedidoRepository, kafkaPublisher, rabbitPublisher);
        orden.verify(pedidoRepository).save(entidadCaptor.capture());
        orden.verify(kafkaPublisher).publicarEventoPedido(any(PedidoEventoDTO.class));
        orden.verify(rabbitPublisher).publicarPedidoAceptado(any(PedidoEvento.class));

        PedidoEntity guardada = entidadCaptor.getValue();
        assertEquals("PED-4200", guardada.getIdPedido());
        assertEquals("CREADO", guardada.getEstado());
        assertEquals(0, BigDecimal.valueOf(29000).compareTo(guardada.getTotal()));
    }

    @Test
    void entregarYCancelarPedido_actualizanEstadoEnBdYPublicanEnKafka() {
        PedidoEntity entidad = new PedidoEntity();
        entidad.setIdPedido("PED-4200");
        entidad.setEstado("CREADO");

        when(pedidoRepository.findByIdPedido("PED-4200")).thenReturn(Optional.of(entidad));
        when(pedidoRepository.save(any(PedidoEntity.class))).thenAnswer(inv -> inv.getArgument(0));
        when(kafkaPublisher.publicarEventoPedido(any(PedidoEventoDTO.class)))
                .thenReturn(CompletableFuture.completedFuture(null));

        pedidoService.entregarPedido(4200L, Map.of("calificacion", 5));
        assertEquals("ENTREGADO", entidad.getEstado());

        pedidoService.cancelarPedido(4200L, "Cliente canceló");
        assertEquals("CANCELADO", entidad.getEstado());

        verify(pedidoRepository, org.mockito.Mockito.times(2)).save(entidad);
        verify(kafkaPublisher, org.mockito.Mockito.times(2)).publicarEventoPedido(any(PedidoEventoDTO.class));
    }
}
