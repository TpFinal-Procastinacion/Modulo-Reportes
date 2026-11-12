-- Historial en tiempo real de los eventos que publica el Módulo de eventos (exchange "eventos").
-- Lo escribe solo el Módulo de reportes (ingesta); lo leen APIAdmin y analytics.
-- Flyway lo crea en el schema "ingesta" (ver DbStoreConfig): las tablas del ETL quedan en public.
-- Convención de la base anti_procrastinacion (constitution.md §3 de APIAdmin/ETL):
-- timestamps en epoch milisegundos (BIGINT) y días calendario como TEXT 'YYYY-MM-DD'.

CREATE TABLE fact_events (
    event_id      VARCHAR(64)   PRIMARY KEY,   -- SHA-256 de eventType + cuerpo: idempotencia
    event_type    VARCHAR(50)   NOT NULL,      -- streak_broken, challenge_started, ...
    user_id       VARCHAR(128),                -- NULL en eventos de grupo. Sin FK a dim_users:
                                               -- el evento puede llegar antes de que el ETL cree al usuario
    group_id      VARCHAR(128),                -- NULL en eventos de usuario
    challenge_id  VARCHAR(128),                -- solo challenge_started / challenge_ended
    event_date    TEXT          NOT NULL,      -- 'YYYY-MM-DD': día del evento en hora de Argentina
    occurred_at   BIGINT,                      -- epoch ms: timestamp del evento (cuándo lo detectó eventos)
    received_at   BIGINT        NOT NULL,      -- epoch ms: cuándo lo recibió reportes
    payload       JSONB         NOT NULL,      -- el JSON completo (campos propios de cada tipo)
    recorded_at   BIGINT        NOT NULL DEFAULT (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT  -- epoch ms
);

CREATE INDEX idx_fe_type_date  ON fact_events(event_type, event_date);
CREATE INDEX idx_fe_user_date  ON fact_events(user_id, event_date);
CREATE INDEX idx_fe_group_date ON fact_events(group_id, event_date);
