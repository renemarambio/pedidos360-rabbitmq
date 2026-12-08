package cl.duoc.dsy1107.pedidos360.pedidos.service;

import cl.duoc.dsy1107.pedidos360.mensajeria.evento.PedidoEvento;
import cl.duoc.dsy1107.pedidos360.mensajeria.evento.PedidoEventoDTO;
import cl.duoc.dsy1107.pedidos360.mensajeria.evento.TipoEventoPedido;
import cl.duoc.dsy1107.pedidos360.mensajeria.publicacion.KafkaPedidoEventPublisher;
import cl.duoc.dsy1107.pedidos360.mensajeria.publicacion.PedidoEventPublisher;
import cl.duoc.dsy1107.pedidos360.pedidos.api.dto.ActualizarPedidoRequest;
import cl.duoc.dsy1107.pedidos360.pedidos.api.dto.CrearPedidoRequest;
import cl.duoc.dsy1107.pedidos360.pedidos.api.dto.PedidoSolicitud;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoEntity;
import cl.duoc.dsy1107.pedidos360.pedidos.persistencia.PedidoRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.util.StringUtils;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Lógica de negocio de pedidos.
 * Coordina la persistencia JPA, la mensajería asíncrona (RabbitMQ) y el streaming de eventos (Apache Kafka).
 */
@Service
public class PedidoService {

    private static final Logger log = LoggerFactory.getLogger(PedidoService.class);
    private static final BigDecimal TOTAL_POR_DEFECTO = BigDecimal.valueOf(15990);

    private final PedidoEventPublisher rabbitPublisher;
    private final KafkaPedidoEventPublisher kafkaPublisher;
    private final PedidoRepository pedidoRepository;

    public PedidoService(
            PedidoEventPublisher rabbitPublisher,
            KafkaPedidoEventPublisher kafkaPublisher,
            PedidoRepository pedidoRepository) {
        this.rabbitPublisher = rabbitPublisher;
        this.kafkaPublisher = kafkaPublisher;
        this.pedidoRepository = pedidoRepository;
    }

    /** Pedido creado desde el catálogo web. Persiste en BD, emite evento OrderCreated a Kafka y distribuye a RabbitMQ. */
    public PedidoEvento crearPedido(CrearPedidoRequest request) {
        String idPedido = request.idPedido() != null
                ? request.idPedido()
                : "PED-" + ThreadLocalRandom.current().nextInt(1000, 10000);
        long pedidoId = Long.parseLong(idPedido.substring("PED-".length()));
        BigDecimal total = request.precio().multiply(BigDecimal.valueOf(request.cantidad()));
        String usuario = obtenerUsuarioActual();

        // 0. Persistencia inicial en base de datos antes de publicar eventos
        PedidoEntity entidad = pedidoRepository.findByIdPedido(idPedido).orElseGet(PedidoEntity::new);
        entidad.setIdPedido(idPedido);
        entidad.setProductoId(request.productoId());
        entidad.setNombreProducto(request.nombreProducto());
        entidad.setCantidad(request.cantidad());
        entidad.setPrecioUnitario(request.precio());
        entidad.setTotal(total);
        entidad.setEstado("CREADO");
        entidad.setUsuario(usuario);
        pedidoRepository.save(entidad);

        Map<String, Object> metadatos = new LinkedHashMap<>();
        metadatos.put("origen", "FRONTEND_CATALOGO");
        metadatos.put("timestamp", request.fecha() != null ? request.fecha() : LocalDateTime.now().toString());
        metadatos.put("idPedido", idPedido);
        metadatos.put("productoId", request.productoId());
        metadatos.put("nombreProducto", request.nombreProducto());
        metadatos.put("cantidad", request.cantidad());
        metadatos.put("precioUnitario", request.precio());
        metadatos.put("total", total);
        metadatos.put("usuario", usuario);

        PedidoEvento evento = new PedidoEvento(
                UUID.randomUUID().toString(),
                pedidoId,
                "cliente-" + pedidoId + "@pedidos360.cl",
                total,
                request.falloNotificaciones(),
                request.falloCocina(),
                request.falloDocumentos(),
                metadatos);

        // 1. Streaming de evento OrderCreated a Apache Kafka con espera síncrona de ACK
        PedidoEventoDTO kafkaEvento = PedidoEventoDTO.crear(
                TipoEventoPedido.ORDER_CREATED.getCodigo(),
                pedidoId,
                metadatos,
                evento.eventoId()
        );
        try {
            kafkaPublisher.publicarEventoPedido(kafkaEvento).get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            log.error("[PEDIDO-SERVICE] Error esperando ack de Kafka para OrderCreated de pedidoId {}: {}", pedidoId, ex.getMessage(), ex);
            throw new RuntimeException("Error al publicar evento OrderCreated en Kafka", ex);
        }

        // 2. Publicación en RabbitMQ SOLO después de confirmar persistencia en Kafka
        rabbitPublisher.publicarPedidoAceptado(evento);

        return evento;
    }

    /** Pedido de laboratorio para probar el flujo y los fallos controlados. Emite OrderAccepted. */
    public PedidoEvento aceptarPedido(PedidoSolicitud solicitud) {
        long pedidoId = solicitud.pedidoId() != null
                ? solicitud.pedidoId()
                : ThreadLocalRandom.current().nextLong(10000, 100000);
        String email = solicitud.clienteEmail() != null && !solicitud.clienteEmail().isBlank()
                ? solicitud.clienteEmail()
                : "cliente" + pedidoId + "@pedidos360.cl";
        BigDecimal total = solicitud.total() != null ? solicitud.total() : TOTAL_POR_DEFECTO;

        Map<String, Object> metadatos = new LinkedHashMap<>();
        metadatos.put("origen", "API_LAB");
        metadatos.put("timestamp", LocalDateTime.now().toString());
        metadatos.put("total", total);

        PedidoEvento evento = new PedidoEvento(
                UUID.randomUUID().toString(),
                pedidoId,
                email,
                total,
                solicitud.falloNotificaciones(),
                solicitud.falloCocina(),
                solicitud.falloDocumentos(),
                metadatos);

        // 1. Streaming de evento OrderAccepted a Apache Kafka con espera síncrona de ACK
        PedidoEventoDTO kafkaEvento = PedidoEventoDTO.crear(
                TipoEventoPedido.ORDER_ACCEPTED.getCodigo(),
                pedidoId,
                metadatos,
                evento.eventoId()
        );
        try {
            kafkaPublisher.publicarEventoPedido(kafkaEvento).get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            log.error("[PEDIDO-SERVICE] Error esperando ack de Kafka para OrderAccepted de pedidoId {}: {}", pedidoId, ex.getMessage(), ex);
            throw new RuntimeException("Error al publicar evento OrderAccepted en Kafka", ex);
        }

        // 2. Publicación en RabbitMQ SOLO después de confirmar persistencia en Kafka
        rabbitPublisher.publicarPedidoAceptado(evento);

        return evento;
    }

    /**
     * Actualiza el estado de un pedido en BD (si existe) y emite el evento correspondiente a Kafka.
     * La clave (Key) es pedidoId, garantizando el orden cronológico en la misma partición.
     */
    public PedidoEventoDTO actualizarEstadoPedido(Long pedidoId, String tipoEvento, Map<String, Object> detalles) {
        pedidoRepository.findByIdPedido("PED-" + pedidoId).ifPresent(entidad -> {
            entidad.setEstado(mapearEstado(tipoEvento));
            pedidoRepository.save(entidad);
        });

        Map<String, Object> payload = detalles != null ? new LinkedHashMap<>(detalles) : new LinkedHashMap<>();
        payload.putIfAbsent("pedidoId", pedidoId);
        payload.putIfAbsent("actualizadoEn", LocalDateTime.now().toString());

        PedidoEventoDTO evento = PedidoEventoDTO.crear(
                tipoEvento,
                pedidoId,
                payload,
                UUID.randomUUID().toString()
        );

        try {
            kafkaPublisher.publicarEventoPedido(evento).get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            log.error("[PEDIDO-SERVICE] Error esperando ack de Kafka para {} de pedidoId {}: {}", tipoEvento, pedidoId, ex.getMessage(), ex);
            throw new RuntimeException("Error al publicar evento " + tipoEvento + " en Kafka", ex);
        }
        return evento;
    }

    /** Emite evento OrderDelivered a Kafka y actualiza el estado a ENTREGADO en BD. */
    public PedidoEventoDTO entregarPedido(Long pedidoId, Map<String, Object> detalles) {
        return actualizarEstadoPedido(pedidoId, TipoEventoPedido.ORDER_DELIVERED.getCodigo(), detalles);
    }

    /** Emite evento OrderCancelled a Kafka y actualiza el estado a CANCELADO en BD. */
    public PedidoEventoDTO cancelarPedido(Long pedidoId, String motivo) {
        Map<String, Object> detalles = new LinkedHashMap<>();
        detalles.put("motivoCancelacion", motivo != null ? motivo : "Cancelado por el usuario");
        return actualizarEstadoPedido(pedidoId, TipoEventoPedido.ORDER_CANCELLED.getCodigo(), detalles);
    }

    /** Emite evento con flag de error forzado para probar reintentos y DLT en auditoría Kafka. */
    public PedidoEventoDTO simularFalloDlt(Long pedidoId) {
        Map<String, Object> detalles = new LinkedHashMap<>();
        detalles.put("simularErrorAuditoria", true);
        detalles.put("motivo", "Demostración de reintentos y desvío a DLT");
        return actualizarEstadoPedido(pedidoId, "OrderAuditErrorSimulation", detalles);
    }

    /** Publica un evento de monitoreo en RabbitMQ topic exchange. */
    public String publicarEventoMonitoreo(String routingKey, Map<String, Object> payload) {
        Map<String, Object> datos = payload != null ? new LinkedHashMap<>(payload) : new LinkedHashMap<>();
        datos.putIfAbsent("timestamp", LocalDateTime.now().toString());
        return rabbitPublisher.publicarEventoMonitoreo(routingKey, datos);
    }

    /** Lista pedidos desde BD, filtrados por usuario si corresponde. */
    public List<PedidoEntity> listarPedidos(String usuario, boolean todos) {
        if (todos || !StringUtils.hasText(usuario)) {
            return pedidoRepository.findAllByOrderByFechaCreacionDesc();
        }
        return pedidoRepository.findByUsuarioOrderByFechaCreacionDesc(usuario);
    }

    /** Busca un pedido por su identificador de negocio (ej. PED-1234). */
    public PedidoEntity obtenerPorIdPedido(String idPedido) {
        return pedidoRepository.findByIdPedido(idPedido)
                .orElseThrow(() -> new PedidoNoEncontradoException(idPedido));
    }

    /** Actualiza cantidad y/o estado de un pedido existente en BD. */
    @Transactional
    public PedidoEntity actualizarPedido(String idPedido, ActualizarPedidoRequest request) {
        PedidoEntity entidad = obtenerPorIdPedido(idPedido);
        if (request.cantidad() != null) {
            entidad.setCantidad(request.cantidad());
            entidad.setTotal(entidad.getPrecioUnitario().multiply(BigDecimal.valueOf(request.cantidad())));
        }
        if (StringUtils.hasText(request.estado())) {
            entidad.setEstado(request.estado().trim());
        }
        return pedidoRepository.save(entidad);
    }

    /** Elimina un pedido existente de BD. */
    @Transactional
    public void eliminarPedido(String idPedido) {
        PedidoEntity entidad = obtenerPorIdPedido(idPedido);
        pedidoRepository.delete(entidad);
    }

    /** Resuelve el identificador de usuario a partir del JWT ({@code email} o {@code sub}), o {@code "anonimo"}. */
    public static String resolverUsuario(Jwt jwt) {
        if (jwt == null) {
            return "anonimo";
        }
        String email = jwt.getClaimAsString("email");
        if (StringUtils.hasText(email)) {
            return email;
        }
        String sub = jwt.getSubject();
        if (StringUtils.hasText(sub)) {
            return sub;
        }
        return "anonimo";
    }

    private String obtenerUsuarioActual() {
        Authentication auth = SecurityContextHolder.getContext().getAuthentication();
        if (auth != null && auth.getPrincipal() instanceof Jwt jwt) {
            return resolverUsuario(jwt);
        }
        return "anonimo";
    }

    private static String mapearEstado(String tipoEvento) {
        if (!StringUtils.hasText(tipoEvento)) {
            return "ACTUALIZADO";
        }
        return switch (tipoEvento) {
            case "OrderCreated" -> "CREADO";
            case "OrderAccepted" -> "ACEPTADO";
            case "OrderPreparing" -> "EN_PREPARACION";
            case "OrderDispatched" -> "DESPACHADO";
            case "OrderDelivered" -> "ENTREGADO";
            case "OrderCancelled" -> "CANCELADO";
            default -> tipoEvento;
        };
    }
}
