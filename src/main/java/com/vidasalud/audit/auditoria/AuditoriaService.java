package com.vidasalud.audit.auditoria;

import com.vidasalud.audit.eventos.CitaEvento;
import com.vidasalud.audit.eventos.MensajeInvalidoException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.Objects;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Guarda el timeline de cada cita. Un evento repetido (entrega "al menos una vez") se ignora si ya
 * existe una entrada con el mismo tipo y la misma marca de tiempo para esa cita.
 */
@Service
public class AuditoriaService {

    private final Map<Long, List<EntradaAuditoria>> porCita = new ConcurrentHashMap<>();
    private final Deque<EntradaAuditoria> recientes = new ArrayDeque<>();
    private final int capacidadRecientes;

    public AuditoriaService(@Value("${vidasalud.kafka.capacidad-recientes:200}") int capacidadRecientes) {
        this.capacidadRecientes = capacidadRecientes;
    }

    /** @return true si la entrada es nueva y se guardó; false si era un duplicado. */
    public synchronized boolean registrar(CitaEvento evento, int particion, long offset) {
        if (evento == null || evento.citaId() == null || evento.tipo() == null) {
            throw new MensajeInvalidoException("Evento sin citaId o tipo (partición " + particion + ", offset " + offset + ")");
        }
        EntradaAuditoria entrada = new EntradaAuditoria(evento.citaId(), evento.tipo(), evento.estado(),
                evento.servicioId(), evento.boxId(), evento.ocurridoEn(), particion, offset, evento.responsable());

        List<EntradaAuditoria> timeline = porCita.computeIfAbsent(evento.citaId(), id -> new ArrayList<>());
        boolean duplicada = timeline.stream().anyMatch(e ->
                e.tipo().equals(entrada.tipo()) && Objects.equals(e.ocurridoEn(), entrada.ocurridoEn()));
        if (duplicada) {
            return false;
        }
        timeline.add(entrada);
        timeline.sort((a, b) -> Objects.compare(a.ocurridoEn(), b.ocurridoEn(),
                Comparator.nullsFirst(Comparator.naturalOrder())));

        recientes.addFirst(entrada);
        while (recientes.size() > capacidadRecientes) {
            recientes.removeLast();
        }
        return true;
    }

    public synchronized List<EntradaAuditoria> timelineDe(Long citaId) {
        return List.copyOf(porCita.getOrDefault(citaId, List.of()));
    }

    public synchronized List<EntradaAuditoria> eventosRecientes(int limite) {
        return recientes.stream().limit(limite).toList();
    }
}
