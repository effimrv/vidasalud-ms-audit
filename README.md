# vidasalud-ms-audit

Consumidor Kafka que construye el timeline de auditoría de cada cita.

Puerto `8085`. Tópico consumido: `appointments.events`, grupo `vidasalud-audit`. Mensajes no procesables → `appointments.events.DLT`.

## Endpoints (roles Admin y Auditor, solo lectura, JWT de Entra ID)

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/audit/citas/{citaId}/timeline` | Cambios de una cita en orden cronológico, con partición y offset de origen |
| GET | `/api/audit/eventos?limite=50` | Eventos más recientes de todas las citas |

Detalle completo: [mensajeria-kafka.md](https://github.com/effimrv/vidasalud-docs/blob/main/mensajeria-kafka.md) (repo vidasalud-docs).

## Ejecutar

Requiere el clúster Kafka de `vidasalud-infra`.

```bash
mvn test
KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094 SEGURIDAD_HABILITADA=false mvn spring-boot:run
```
