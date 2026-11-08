package com.vidasalud.audit.auditoria;

import com.vidasalud.audit.eventos.CitaEvento;
import com.vidasalud.audit.eventos.MensajeInvalidoException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Los comodines y los extractores de AssertJ no declaran nulabilidad: se silencia ese aviso del IDE. */
@SuppressWarnings("null")
class AuditoriaServiceTest {

    private AuditoriaService auditoria;

    @BeforeEach
    void preparar() {
        auditoria = new AuditoriaService(3);
    }

    @Test
    void elTimelineQuedaEnOrdenCronologico() {
        auditoria.registrar(evento(1L, "CONFIRMADA", "2026-11-08T10:01:00Z"), 0, 5L);
        auditoria.registrar(evento(1L, "CREADA", "2026-11-08T10:00:00Z"), 2, 9L);

        assertThat(auditoria.timelineDe(1L)).extracting(EntradaAuditoria::tipo).containsExactly("CREADA", "CONFIRMADA");
    }

    @Test
    void cadaEntradaGuardaSuParticionYOffset() {
        auditoria.registrar(evento(4L, "CREADA", "2026-11-08T10:00:00Z"), 1, 42L);

        EntradaAuditoria entrada = auditoria.timelineDe(4L).get(0);
        assertThat(entrada.particion()).isEqualTo(1);
        assertThat(entrada.offset()).isEqualTo(42L);
    }

    @Test
    void unEventoRepetidoNoSeAuditaDosVeces() {
        CitaEvento creada = evento(2L, "CREADA", "2026-11-08T10:00:00Z");
        auditoria.registrar(creada, 0, 1L);
        auditoria.registrar(creada, 0, 1L);

        assertThat(auditoria.timelineDe(2L)).hasSize(1);
    }

    @Test
    void losRecientesRespetanLaCapacidad() {
        for (long id = 1; id <= 5; id++) {
            auditoria.registrar(evento(id, "CREADA", "2026-11-08T10:00:00Z"), 0, id);
        }

        assertThat(auditoria.eventosRecientes(10)).hasSize(3);
        assertThat(auditoria.eventosRecientes(10).get(0).citaId()).isEqualTo(5L);
    }

    @Test
    void unEventoSinCitaSeRechazaComoMensajeInvalido() {
        assertThatThrownBy(() -> auditoria.registrar(new CitaEvento("CREADA", null, null, null, null, Instant.now(), null), 0, 0L))
                .isInstanceOf(MensajeInvalidoException.class);
    }

    private static CitaEvento evento(Long citaId, String tipo, String ocurridoEn) {
        return new CitaEvento(tipo, citaId, 1L, 1L, tipo, Instant.parse(ocurridoEn), "Sistema");
    }
}
