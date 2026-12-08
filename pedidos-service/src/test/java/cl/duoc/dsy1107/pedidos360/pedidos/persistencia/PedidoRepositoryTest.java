package cl.duoc.dsy1107.pedidos360.pedidos.persistencia;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;

import java.math.BigDecimal;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pruebas del repositorio JPA con base de datos H2 en memoria.
 */
@DataJpaTest
class PedidoRepositoryTest {

    @Autowired
    private PedidoRepository pedidoRepository;

    @Test
    void guardarYBuscarPorIdPedidoYUsuario() {
        PedidoEntity pedido = new PedidoEntity();
        pedido.setIdPedido("PED-7701");
        pedido.setProductoId("PROD-101");
        pedido.setNombreProducto("Burger Gourmet 360");
        pedido.setCantidad(2);
        pedido.setPrecioUnitario(BigDecimal.valueOf(12990));
        pedido.setTotal(BigDecimal.valueOf(25980));
        pedido.setEstado("CREADO");
        pedido.setUsuario("usuario1@duoc.cl");

        PedidoEntity guardado = pedidoRepository.save(pedido);

        assertNotNull(guardado.getId());
        assertNotNull(guardado.getFechaCreacion());
        assertNotNull(guardado.getFechaActualizacion());

        Optional<PedidoEntity> encontrado = pedidoRepository.findByIdPedido("PED-7701");
        assertTrue(encontrado.isPresent());
        assertEquals("Burger Gourmet 360", encontrado.get().getNombreProducto());
        assertEquals(0, BigDecimal.valueOf(25980).compareTo(encontrado.get().getTotal()));

        List<PedidoEntity> porUsuario = pedidoRepository.findByUsuarioOrderByFechaCreacionDesc("usuario1@duoc.cl");
        assertEquals(1, porUsuario.size());
        assertEquals("PED-7701", porUsuario.get(0).getIdPedido());
    }
}
