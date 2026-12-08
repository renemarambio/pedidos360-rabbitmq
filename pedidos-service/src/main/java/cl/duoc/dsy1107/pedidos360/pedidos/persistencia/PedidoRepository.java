package cl.duoc.dsy1107.pedidos360.pedidos.persistencia;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;

/**
 * Repositorio Spring Data JPA para consultar y persistir pedidos.
 */
public interface PedidoRepository extends JpaRepository<PedidoEntity, Long> {

    Optional<PedidoEntity> findByIdPedido(String idPedido);

    List<PedidoEntity> findByUsuarioOrderByFechaCreacionDesc(String usuario);

    List<PedidoEntity> findAllByOrderByFechaCreacionDesc();
}
