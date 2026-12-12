package pe.ffernacu.domain.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Evento {
    private String codigoSaga;
    private String codigoEvento;
    private String tipo;
    private String fechaProceso;
}
