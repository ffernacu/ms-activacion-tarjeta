package pe.ffernacu.infrastructure.in.consumer;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import pe.ffernacu.domain.model.Evento;

@Slf4j
@Component
public class EventoConsumer {

    @KafkaListener(
            topics = "${app.kafka.topic.consumer.solicitud.tarjeta}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onSolicitudTarjeta(
            @Payload String payloadCrudo,
            @Header(name = KafkaHeaders.RECEIVED_KEY, required = false) String codigoEvento,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.info("Mensaje crudo recibido | key: {} | Particion: {} | Offset: {} | Payload: {}",
                codigoEvento, partition, offset, payloadCrudo);
    }

    public void onSolicitudTarjeta(@Payload Evento evento,
                                   @Header(KafkaHeaders.RECEIVED_KEY) String codigoEvento,
                                   @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                   @Header(KafkaHeaders.OFFSET) long offset){
        log.info("Evento recibido | key: {} | Particion: {} | Offset: {} | Payload: {}",
                codigoEvento, partition, offset, evento);
        try {
            // 1. Validar idempotencia usando evento.getCodigoEvento()
            // 2. Ejecutar la lógica de negocio
            log.info("Evento procesado");

        } catch (Exception e) {
            log.error("Error procesando el evento con código {}: {}", codigoEvento, e.getMessage(), e);
            // Lanzar la excepción activa los reintentos o envía el mensaje al Dead Letter Topic (DLT)
            throw e;
        }
    }

}
