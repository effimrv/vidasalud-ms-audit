package com.vidasalud.audit.auditoria;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.lang.NonNull;

import java.util.Map;

/**
 * Tópico de salida del timeline de auditoría, leído desde {@code vidasalud.kafka.topicos.timeline}.
 * Política compact,delete: se conserva el último registro por clave y se borra lo más viejo que la retención.
 */
@ConfigurationProperties(prefix = "vidasalud.kafka.topicos.timeline")
public record KafkaTimelineProperties(@NonNull String nombre, int particiones, short replicas,
                                      @NonNull Map<String, String> configuracion) {

    public KafkaTimelineProperties {
        if (nombre == null || nombre.isBlank()) {
            throw new IllegalStateException("Falta vidasalud.kafka.topicos.timeline.nombre en application.yml");
        }
        if (particiones < 1 || replicas < 1) {
            throw new IllegalStateException("El tópico " + nombre + " necesita particiones y réplicas mayores que 0");
        }
        configuracion = configuracion == null ? Map.of() : Map.copyOf(configuracion);
    }
}
