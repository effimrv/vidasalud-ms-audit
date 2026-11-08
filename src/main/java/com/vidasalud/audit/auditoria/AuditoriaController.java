package com.vidasalud.audit.auditoria;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * API de auditoría (roles Admin y Auditor, solo lectura).
 *
 * <pre>
 * GET /api/audit/citas/{citaId}/timeline   cambios de una cita en orden cronológico
 * GET /api/audit/eventos?limite=50         eventos más recientes de todas las citas
 * </pre>
 */
@RestController
@RequestMapping("/api/audit")
public class AuditoriaController {

    private final AuditoriaService auditoria;

    public AuditoriaController(AuditoriaService auditoria) {
        this.auditoria = auditoria;
    }

    @GetMapping("/citas/{citaId}/timeline")
    public List<EntradaAuditoria> timeline(@PathVariable Long citaId) {
        return auditoria.timelineDe(citaId);
    }

    @GetMapping("/eventos")
    public List<EntradaAuditoria> recientes(@RequestParam(defaultValue = "50") int limite) {
        return auditoria.eventosRecientes(Math.max(1, Math.min(limite, 200)));
    }
}
