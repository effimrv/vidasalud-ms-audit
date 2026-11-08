package com.vidasalud.audit.auditoria;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Los comodines de Mockito no declaran nulabilidad: se silencia ese aviso del IDE. */
@SuppressWarnings({"null", "unchecked"})
class TimelinePublisherTest {

    private KafkaTemplate<String, EntradaAuditoria> kafkaTemplate;
    private TimelinePublisher publisher;

    @BeforeEach
    void preparar() {
        kafkaTemplate = mock(KafkaTemplate.class);
        when(kafkaTemplate.send(anyString(), anyString(), any(EntradaAuditoria.class)))
                .thenReturn(CompletableFuture.completedFuture((SendResult<String, EntradaAuditoria>) null));
        publisher = new TimelinePublisher(kafkaTemplate, new KafkaTimelineProperties("audit.timeline", 3, (short) 3,
                Map.of("cleanup.policy", "compact,delete")));
    }

    @Test
    void publicaLaEntradaEnElTimelineConUnaClavePorEvento() {
        Instant instante = Instant.parse("2026-11-08T10:00:00Z");
        EntradaAuditoria entrada = new EntradaAuditoria(7L, "CREADA", "SOLICITADA", 1L, null, instante, 2, 40L, "Paciente");

        publisher.publicar(entrada);

        verify(kafkaTemplate).send(eq("audit.timeline"), eq("7:CREADA:" + instante), eq(entrada));
    }

    @Test
    void siKafkaFallaNoRompeElConsumo() {
        when(kafkaTemplate.send(anyString(), anyString(), any(EntradaAuditoria.class)))
                .thenThrow(new IllegalStateException("sin brokers"));

        assertThatCode(() -> publisher.publicar(
                new EntradaAuditoria(1L, "CERRADA", "CERRADA", 1L, 2L, Instant.now(), 0, 0L, "Sistema")))
                .doesNotThrowAnyException();
    }
}
