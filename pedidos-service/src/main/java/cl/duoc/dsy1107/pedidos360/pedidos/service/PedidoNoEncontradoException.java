package cl.duoc.dsy1107.pedidos360.pedidos.service;

/**
 * Excepción lanzada cuando un pedido solicitado no existe en base de datos.
 */
public class PedidoNoEncontradoException extends RuntimeException {

    public PedidoNoEncontradoException(String idPedido) {
        super("No existe el pedido con idPedido: " + idPedido);
    }
}
