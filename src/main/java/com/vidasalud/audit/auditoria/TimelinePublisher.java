package com.vidasalud.audit.auditoria;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

/**
 * Productor del tópico audit.timeline. Publica cada entrada nueva del timeline para que otros servicios
 * (ms-report) la consuman. La clave es "citaId:tipo:instante": una clave por evento, así la compactación
 * solo elimina repeticiones del mismo evento y no el historial.
 */
@Component
public class TimelinePublisher {

    private static final Logger log = LoggerFactory.getLogger(TimelinePublisher.class);

    private final KafkaTemplate<String, EntradaAuditoria> kafkaTemplate;
    private final KafkaTimelineProperties props;

    public TimelinePublisher(KafkaTemplate<String, EntradaAuditoria> kafkaTemplate, KafkaTimelineProperties props) {
        this.kafkaTemplate = kafkaTemplate;
        this.props = props;
    }

    public void publicar(EntradaAuditoria entrada) {
        String clave = clave(entrada);
        try {
            kafkaTemplate.send(props.nombre(), clave, entrada).whenComplete((resultado, error) -> {
                if (error != null) {
                    log.error("No se pudo publicar en {} la entrada {}: {}", props.nombre(), clave, error.getMessage());
                }
            });
        } catch (RuntimeException e) {
            log.error("Kafka no aceptó la entrada {} para {}: {}", clave, props.nombre(), e.getMessage());
        }
    }

    static @NonNull String clave(EntradaAuditoria entrada) {
        return entrada.citaId() + ":" + entrada.tipo() + ":" + entrada.ocurridoEn();
    }
}
