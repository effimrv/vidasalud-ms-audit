package com.vidasalud.audit.eventos;

import com.vidasalud.audit.auditoria.AuditoriaService;
import com.vidasalud.audit.auditoria.EntradaAuditoria;
import com.vidasalud.audit.auditoria.TimelinePublisher;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.lang.NonNull;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * Consumidor de auditoría: registra cada cambio de cita con su origen (partición y offset del broker) y
 * publica las entradas nuevas en audit.timeline. La lógica vive en {@link AuditoriaService}.
 * <p>
 * El timeline vive en memoria: al arrancar, cada partición se relee desde el inicio de la retención para
 * reconstruirlo. Los duplicados se descartan, así que la repetición no altera el resultado.
 */
@Component
public class CitaEventosListener implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(CitaEventosListener.class);

    private final AuditoriaService auditoria;
    private final TimelinePublisher timeline;
    private final Set<TopicPartition> reprocesadas = ConcurrentHashMap.newKeySet();

    public CitaEventosListener(AuditoriaService auditoria, TimelinePublisher timeline) {
        this.auditoria = auditoria;
        this.timeline = timeline;
    }

    @KafkaListener(
            id = "audit-citas",
            topics = "${vidasalud.kafka.topicos.citas.nombre}",
            groupId = "${vidasalud.kafka.grupos.auditoria}",
            concurrency = "3")
    public void recibir(@Payload(required = false) CitaEvento evento,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int particion,
                        @Header(KafkaHeaders.OFFSET) long offset) {
        if (auditoria.registrar(evento, particion, offset)) {
            EntradaAuditoria entrada = new EntradaAuditoria(evento.citaId(), evento.tipo(), evento.estado(),
                    evento.servicioId(), evento.boxId(), evento.ocurridoEn(), particion, offset, evento.responsable());
            timeline.publicar(entrada);
        }
    }

    @Override
    public void onPartitionsAssigned(@NonNull Map<TopicPartition, Long> asignaciones, @NonNull ConsumerSeekCallback callback) {
        Set<TopicPartition> nuevas = asignaciones.keySet().stream()
                .filter(tp -> reprocesadas.add(tp))
                .collect(Collectors.toSet());
        if (!nuevas.isEmpty()) {
            callback.seekToBeginning(nuevas);
            log.info("Reconstruyendo timeline desde el inicio de la retención en {}", nuevas);
        }
    }
}
