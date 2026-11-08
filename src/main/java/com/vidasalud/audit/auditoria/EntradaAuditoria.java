package com.vidasalud.audit.auditoria;

import java.time.Instant;

/**
 * Un cambio de una cita dentro del timeline.
 *
 * @param particion partición del tópico de donde llegó el evento
 * @param offset    posición del evento dentro de esa partición (trazabilidad)
 */
public record EntradaAuditoria(
        Long citaId,
        String tipo,
        String estado,
        Long servicioId,
        Long boxId,
        Instant ocurridoEn,
        int particion,
        long offset,
        String responsable) {}
