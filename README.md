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
| La base (PostgreSQL o Firestore) falla 3 veces seguidas (500 ms, 1 s) | NACK → `reportes.eventos.dlq` |

Cada evento se guarda como `RecordedEvent`: `eventId`, `eventType`, `userId`, `groupId`, `occurredAt`
(timestamp del evento), `receivedAt` y el JSON completo (`payload`).

## Base de datos

El consumidor guarda a través de la interfaz `repository/EventStore`. Hay tres implementaciones:

| `REPORTES_STORE` | Implementación | Para qué |
|---|---|---|
| `memory` (por defecto) | `InMemoryEventStore` | Probar sin base: guarda en memoria y loguea cada evento. Se pierde al reiniciar. |
| `db` | `JdbcEventStore` | PostgreSQL. Necesita `REPORTES_DB_URL`, `REPORTES_DB_USER` y `REPORTES_DB_PASS`. |
| `firestore` | `FirestoreEventStore` | Firestore, colección `report_events`. Necesita `FIREBASE_PROJECT_ID` y `FIREBASE_SERVICE_ACCOUNT_JSON`. |

Cada modo solo se conecta a su base: con `memory` no hay ninguna, con `db` no se inicializa Firebase y con
`firestore` no existen DataSource ni Flyway.

### Colección `report_events` (Firestore)

Firestore guarda el **estado actual** de la app (la racha de hoy); esta colección guarda la **historia** (qué
pasó y cuándo), que solo existe porque el Módulo de eventos la detecta y la publica. Usa las mismas variables
que el Módulo de eventos, así los dos apuntan al mismo proyecto. El Módulo de eventos no escucha esta
colección, así que escribir en ella no genera eventos nuevos.

Un documento por evento; el **id del documento es el `eventId`**. Se escribe con `create()`, que falla si el
documento ya existe: un mensaje repetido no se cuenta doble.

| Campo | Tipo | Contenido |
|---|---|---|
| `eventId` | string | SHA-256 de eventType + cuerpo (igual al id del documento) |
| `eventType` | string | `streak_broken`, `challenge_started`, ... |
| `userId`, `groupId`, `challengeId` | string o null | Según el tipo de evento |
| `eventDate` | string | `'YYYY-MM-DD'`: día del evento en hora de Argentina (`REPORTES_ZONE`) |
| `occurredAt` | timestamp | Timestamp del evento (null si no vino) |
| `receivedAt` | timestamp | Cuándo lo recibió reportes |
| `recordedAt` | timestamp | Cuándo se escribió (hora del servidor de Firestore) |
| `payload` | map | El JSON completo, campo por campo (`payload.currentStreak`) |

Si Firestore falla o no responde en 10 s, se reintenta igual que con PostgreSQL y después va a la cola de
fallidos. Las reglas de seguridad de Firestore no aplican al Admin SDK; conviene que no le den acceso a
`report_events` a la app del celular.

### Tabla `ingesta.fact_events` (PostgreSQL)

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
| `FIREBASE_PROJECT_ID`, `FIREBASE_SERVICE_ACCOUNT_JSON` (base64) | solo con `REPORTES_STORE=firestore` | — |
| `REPORTES_FIRESTORE_COLLECTION` | no | `report_events` |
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

## Conexión con el panel local

El admin ahora consulta `GET /api/admin/analytics/events/summary?days=30`, con
sesión de administrador y `X-Client-Timezone`. Acepta 7, 30 o 90 días de calendario,
incluido hoy, y devuelve totales, usuarios/grupos distintos, cantidades por tipo
y día y los últimos 20 eventos. Las lecturas están cacheadas por 15 segundos.
El panel muestra la sección **Qué pasó en la app**, con un botón **Ver ejemplo**
que usa datos ficticios solo en pantalla, sin escribirlos en la base.

Para conectar este servicio a la misma base del admin, desde la raíz PROCAS:

```bash
APIAdmin/FastApi/service/.venv/bin/python -B Modulo-Reportes/scripts/run-local.py
```

El script lee las variables de PostgreSQL de `APIAdmin/FastApi/service/.env`,
activa `REPORTES_STORE=db` y ejecuta el JAR. Si falta el JAR, compila con Maven;
si cambiás Java, volvé a compilarlo. No imprime contraseñas ni modifica ese `.env`.
Podés definir `REPORTES_DB_*` y `RABBITMQ_*` en `Modulo-Reportes/.env` para usar
otros valores. Por defecto busca RabbitMQ en `localhost:5672` con guest/guest.
RabbitMQ debe estar activo y el productor debe publicar en su exchange `eventos`.
Para el servidor del equipo, usá su host y puerto AMQP en `RABBITMQ_HOST` y
`RABBITMQ_PORT`. Si requiere TLS, definí `RABBITMQ_SSL=true` (habitualmente puerto
5671); si usa un virtual host propio, definí `RABBITMQ_VHOST`. El puerto del panel
web de RabbitMQ no sirve para recibir mensajes. Al conectarse, Reportes consume
los mensajes disponibles en su cola y los eventos nuevos publicados en `eventos`.
Flyway crea `ingesta.fact_events`; no hace falta ejecutar SQL manualmente.

Comprobación de la API con PostgreSQL y Redis reales (fixtures en tabla temporal):

```bash
cd APIAdmin/FastApi/service
.venv/bin/python -B scripts/check_events_integration.py
```

Sin tabla, la API responde `available=false`; con tabla vacía responde
`available=true` y totales en cero. Una falla de PostgreSQL responde como error,
para no confundir una desconexión con ausencia de eventos. El endpoint no expone
el payload completo del evento. La fecha usa `occurred_at`, o `received_at` si
no llegó una fecha válida; en ese caso el panel lo indica.

## Caso demo en Firebase y panel local (19/11/2026)

Se creó el caso sintético **DEMO · Grupo de estudio retoma la rutina** en el
proyecto Firebase `tpfinal-demo`, documento
`reportes_demo_cases/procas_reportes_demo_20261119`, con tres documentos en su
subcolección `events`. Incluye una racha de siete días perdida, el inicio de un
desafío de estudio de 25 minutos y su finalización. Resultado: 3 eventos,
1 usuario (`demo-estudiante-reportes`) y 1 grupo (`demo-grupo-estudio`). Los IDs
son identidades de ejemplo; no se crearon cuentas ni grupos reales.

El script guarda el caso en Firestore, lo lee y publica los mensajes únicamente
en la cola **local** `reportes.eventos` mediante el exchange por defecto. El
consumidor Java de Reportes escribe `ingesta.fact_events`; el script no inserta
filas de eventos en PostgreSQL. Se verifica que la API muestre los tres IDs y
se invalida únicamente la caché del historial. No publica en `eventos` ni envía
notificaciones. Esta es una publicación manual de prueba: no demuestra que esté
ejecutándose el productor que detecta cambios de Firebase.

Desde la raíz PROCAS:

```bash
APIAdmin/FastApi/service/.venv/bin/python -B Modulo-Reportes/scripts/seed-demo-case.py
APIAdmin/FastApi/service/.venv/bin/python -B Modulo-Reportes/scripts/seed-demo-case.py --apply --project tpfinal-demo
```

El primer comando describe el destino sin escribir. El segundo requiere la API,
PostgreSQL y Reportes activos, y RabbitMQ local con gestión HTTP en 15672 y
credenciales locales guest/guest. La credencial Firebase proviene de la
configuración existente del ETL; no se imprime ni se copia al script. Al
reejecutar se reutilizan cuerpos y fechas guardados; Reportes deduplica por hash.
El documento registra la última verificación local. No sobrescribe casos ajenos.

En el panel, pulsar **Actualizar**, ir a **Qué pasó en la app** y consultar los
últimos 7/30/90 días. Usar datos reales (si está activo el ejemplo ilustrativo,
pulsar **Volver a datos reales**). Los datos son sintéticos persistidos para la
prueba. Si se retiran después, hacerlo por los IDs exactos del caso en Firebase
y PostgreSQL; borrar solo el documento padre no elimina la subcolección.
