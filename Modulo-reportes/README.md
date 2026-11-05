# Módulo de Reportes

Servicio **headless** (sin HTTP) que registra cada evento que publica el Módulo de eventos, para
sacar estadísticas de uso de la app desde el panel admin.

```
                                   ┌──► 7 colas (ranking_changed, ...) ──► Módulo de notificaciones
Módulo de eventos ──► exchange ────┤
                      "eventos"    └──► reportes.eventos (#) ───────────► Módulo de reportes ──► DB de reportes
                      (topic)
```

El Módulo de eventos publica cada evento **una vez** en el exchange `eventos` (routing key = `eventType`).
RabbitMQ entrega **una copia** a cada cola conectada, así reportes registra todo **sin quitarle mensajes
a notificaciones**. La cola `reportes.eventos` recibe todos los eventos (`#`), incluidos los que se
agreguen en el futuro.

## Qué hace con cada mensaje

| Situación | Acción |
|---|---|
| Evento guardado | ACK |
| Mismo mensaje entregado dos veces | ACK, se cuenta una sola vez (mismo `eventId`) |
| JSON inválido o sin `eventType` | NACK → `reportes.eventos.dlq` |
| La base falla 3 veces seguidas (500 ms, 1 s) | NACK → `reportes.eventos.dlq` |

Cada evento se guarda como `RecordedEvent`: `eventId`, `eventType`, `userId`, `groupId`, `occurredAt`
(timestamp del evento), `receivedAt` y el JSON completo (`payload`).

## Base de datos

El consumidor guarda a través de la interfaz `repository/EventStore`. Hay dos implementaciones:

| `REPORTES_STORE` | Implementación | Para qué |
|---|---|---|
| `memory` (por defecto) | `InMemoryEventStore` | Probar sin base: guarda en memoria y loguea cada evento. Se pierde al reiniciar. |
| `db` | `JdbcEventStore` | PostgreSQL. Necesita `REPORTES_DB_URL`, `REPORTES_DB_USER` y `REPORTES_DB_PASS`. |

Con `memory` el módulo no se conecta a ninguna base (DataSource y Flyway solo existen con `db`).

### Tabla `ingesta.fact_events`

Se guarda en la **misma base que usan APIAdmin y el ETL** (`anti_procrastinacion`), así APIAdmin puede leer
los eventos junto con sus tablas. Sigue su convención (constitution.md §3 de APIAdmin/ETL): timestamps en
**epoch milisegundos (`BIGINT`)** y días como **`TEXT 'YYYY-MM-DD'`**.

La crea Flyway al arrancar (`src/main/resources/db/migration`). Vive en el schema propio **`ingesta`**:
Flyway administra solo ese schema, así que las tablas del ETL nocturno (en `public`) no le molestan y no
importa quién cree primero sus tablas. Las migraciones aplicadas **no se editan**: los cambios van en una
migración nueva (`V2__...`).

| Columna | Tipo | Contenido |
|---|---|---|
| `event_id` | `VARCHAR(64)` PK | SHA-256 de eventType + cuerpo. Idempotencia: `INSERT ... ON CONFLICT DO NOTHING` |
| `event_type` | `VARCHAR(50)` | `streak_broken`, `challenge_started`, ... (pueden aparecer tipos nuevos) |
| `user_id` | `VARCHAR(128)` | NULL en eventos de grupo. Sin FK a `dim_users` (el evento puede llegar antes que el ETL) |
| `group_id` | `VARCHAR(128)` | NULL en eventos de usuario |
| `challenge_id` | `VARCHAR(128)` | Solo `challenge_started` / `challenge_ended` |
| `event_date` | `TEXT` | `'YYYY-MM-DD'`: día del evento **en hora de Argentina** (`REPORTES_ZONE`) |
| `occurred_at` | `BIGINT` | Epoch ms: timestamp del evento (cuándo lo detectó el Módulo de eventos) |
| `received_at` | `BIGINT` | Epoch ms: cuándo lo recibió reportes |
| `payload` | `JSONB` | El JSON completo; campos propios de cada tipo (`payload->>'streakDays'`) |
| `recorded_at` | `BIGINT` | Epoch ms: cuándo se insertó la fila |

`event_date` es un atajo en hora de Argentina. Si APIAdmin agrupa por día con la zona del cliente
(`X-Client-Timezone`), como en sus otras métricas, conviene que use `occurred_at`:
`to_timestamp(occurred_at / 1000.0) AT TIME ZONE '<zona>'`.

Índices: `(event_type, event_date)`, `(user_id, event_date)`, `(group_id, event_date)`.

Ejemplo de lectura desde Python:

```python
import pandas as pd
df = pd.read_sql("SELECT * FROM ingesta.fact_events WHERE event_date >= '2026-11-01'", engine)
df["occurred_at"] = pd.to_datetime(df["occurred_at"], unit="ms", utc=True)   # epoch ms -> fecha
detalle = pd.json_normalize(df["payload"])   # columnas por cada campo del JSON
```

Si la base falla, cada evento se reintenta 3 veces (500 ms, 1 s) y después va a `reportes.eventos.dlq`.
Para reprocesarlo, devolverlo **directo a la cola `reportes.eventos`** (no al exchange `eventos`, para que
notificaciones no lo reciba de nuevo); no se duplica porque conserva su `event_id`.

## Variables de entorno

| Variable | Obligatoria | Por defecto |
|---|---|---|
| `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER`, `RABBITMQ_PASS` | sí | — |
| `REPORTES_STORE` | no | `memory` |
| `REPORTES_DB_URL`, `REPORTES_DB_USER`, `REPORTES_DB_PASS` | solo con `REPORTES_STORE=db` | — |
| `REPORTES_ZONE` | no | `America/Argentina/Buenos_Aires` |
| `REPORTES_RETRY_ATTEMPTS` / `REPORTES_RETRY_BACKOFF_MS` | no | `3` / `500` |

## Correr

```bash
mvn test                                   # o: docker run --rm -v "$PWD":/app -w /app maven:3.9-eclipse-temurin-21 mvn test
docker build -t mtn-reportes .
docker run -d --name reportes --env-file .env --network host mtn-reportes
```

Listo cuando aparece `Started ReportesApplication`. Cada evento recibido aparece como
`Evento registrado: eventType=..., userId=..., groupId=...`.

## Despliegue

Igual que los otros módulos: `.github/workflows/deploy.yml` corre los tests, publica
`ghcr.io/tpfinal-procastinacion/modulo-reportes` y avisa a Dokploy por el secret `DOKPLOY_WEBHOOK_URL`.
