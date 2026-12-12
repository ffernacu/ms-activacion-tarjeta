package pe.ffernacu.infrastructure.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@EnableKafka
@Configuration
public class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Value("${app.kafka.dlq.retries}")
    private long retries;

    @Value("${app.kafka.dlq.backoff-ms}")
    private long backoffMs;

    @Value("${app.kafka.topic.consumer.solicitud.tarjeta}")
    private String solicitudTarjetaTopic;

    @Value("${app.kafka.topic.consumer.solicitud.tarjeta.dlq}")
    private String solicitudTarjetaDlqTopic;

    // ==========================================
    // CONFIGURACIÓN AGRUPADA DEL PRODUCTOR
    // ==========================================
    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new DefaultKafkaProducerFactory<>(config);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }

    // ==========================================
    // CONFIGURACIÓN AGRUPADA DEL CONSUMIDOR
    // ==========================================
    @Bean
    public ConsumerFactory<String, Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Manejo seguro de deserialización
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        config.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);

        // 1. Usar JacksonJsonDeserializer como delegado
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class);

        // 2. Confiar en todos los paquetes
        config.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "*");

        // 3. Ignorar el encabezado __TypeId__ del productor (crucial si están en paquetes distintos)
        config.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        // 4. Indicar la clase exacta a la que debe convertir el JSON
        config.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, "pe.ffernacu.domain.model.Evento"); // <-- Pon aquí el paquete exacto de tu clase Evento

        return new DefaultKafkaConsumerFactory<>(config);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.setCommonErrorHandler(errorHandler);
        return factory;
    }

    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> template) {
        Map<String, String> dlqMapping = Map.of(
                solicitudTarjetaTopic, solicitudTarjetaDlqTopic
        );

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                template,
                (record, ex) -> {
                    String targetDlq = dlqMapping.getOrDefault(record.topic(), record.topic() + ".DLT");
                    Throwable causaRaiz = (ex.getCause() != null) ? ex.getCause() : ex;

                    // Log estructurado con etiquetas clave para alertas en Dynatrace / Grafana
                    log.error("[KAFKA-DLQ-ALERT] Enviando mensaje fallido a DLQ | TopicoOrigen={} | TopicoDestino={} | Particion={} | Offset={} | Key={} | Causa={} | Detalle={}",
                            record.topic(),
                            targetDlq,
                            record.partition(),
                            record.offset(),
                            record.key(),
                            causaRaiz.getClass().getSimpleName(),
                            causaRaiz.getMessage(),
                            ex
                    );

                    return new TopicPartition(targetDlq, record.partition());
                }
        );

        FixedBackOff backOff = new FixedBackOff(backoffMs, retries);
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);

        // Opcional: Log ligero (WARN) en cada reintento intermedio para trazabilidad
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("[KAFKA-RETRY] Reintento {} de {} fallido | Topico={} | Offset={} | Key={} | Motivo={}",
                        deliveryAttempt,
                        retries,
                        record.topic(),
                        record.offset(),
                        record.key(),
                        ex.getMessage())
        );

        return errorHandler;
    }
}
