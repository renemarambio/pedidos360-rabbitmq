package cl.duoc.dsy1107.pedidos360.pedidos.api.dto;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Size;

/**
 * Solicitud para actualizar cantidad y/o estado de un pedido existente (PUT /api/pedidos/{idPedido}).
 */
public record ActualizarPedidoRequest(
        @Min(value = 1, message = "debe ser al menos 1")
        @Max(value = 100, message = "no puede superar 100")
        Integer cantidad,

        @Size(min = 2, max = 50, message = "debe tener entre 2 y 50 caracteres")
        String estado
) {
    @AssertTrue(message = "debe indicar al menos cantidad o estado")
    public boolean isAlgunCampoPresente() {
        return cantidad != null || (estado != null && !estado.isBlank());
    }
}
