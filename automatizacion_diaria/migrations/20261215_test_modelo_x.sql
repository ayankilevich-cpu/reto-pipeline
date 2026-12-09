-- ============================================================
-- Migración: Test ciego del modelo de X
-- Fecha: 2026-12-15
-- Crea 2 tablas NUEVAS en processed. No modifica ninguna tabla existente.
-- Rollback: 20261215_test_modelo_x_rollback.sql
--
-- IMPORTANTE: estas tablas NO alimentan gold_dataset ni validaciones_manuales.
-- Son exclusivas para el test de evaluación del modelo propio de X.
-- ============================================================
BEGIN;

-- 1) Muestra congelada (900 estratificados + 60 refuerzo)
CREATE TABLE IF NOT EXISTS processed.muestra_test_x (
    message_uuid      UUID        PRIMARY KEY REFERENCES processed.mensajes(message_uuid),
    estrato           VARCHAR(10) NOT NULL CHECK (estrato IN ('alta','media','baja','refuerzo')),
    semana            DATE,
    n_universo_estrato INTEGER,
    peso              NUMERIC,       -- n_universo_estrato / 300; NULL para refuerzo
    doble_anotacion   BOOLEAN     NOT NULL DEFAULT FALSE,
    creado_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2) Anotaciones del test (guía v23; 3 anotadores fijos)
CREATE TABLE IF NOT EXISTS processed.anotacion_test_x (
    message_uuid                 UUID        NOT NULL REFERENCES processed.muestra_test_x(message_uuid),
    annotator_id                 VARCHAR(50) NOT NULL,
    clasificacion                VARCHAR(10) NOT NULL CHECK (clasificacion IN ('ODIO', 'NO_ODIO', 'DUDOSO')),
    destinatario                 TEXT,
    colectivos                   TEXT[]      NOT NULL DEFAULT '{}',
    insulto_identitario_generico BOOLEAN     NOT NULL DEFAULT FALSE,
    tipo_cruce                   VARCHAR(10) CHECK (tipo_cruce IN ('combinado', 'acumulado')),
    categoria_principal          VARCHAR(100),
    intensidad                   SMALLINT    CHECK (intensidad BETWEEN 1 AND 3),
    narrativas                   TEXT[]      NOT NULL DEFAULT '{}',
    humor_flag                   BOOLEAN     NOT NULL DEFAULT FALSE,
    observaciones                TEXT,
    segundos_anotacion           INTEGER,
    guia_version                 VARCHAR(10) NOT NULL DEFAULT 'v23',
    annotation_ts                TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (message_uuid, annotator_id)
);

CREATE INDEX IF NOT EXISTS idx_anot_testx_annotator ON processed.anotacion_test_x (annotator_id);
CREATE INDEX IF NOT EXISTS idx_anot_testx_clasif    ON processed.anotacion_test_x (clasificacion);
CREATE INDEX IF NOT EXISTS idx_muestra_testx_estrato ON processed.muestra_test_x (estrato);

COMMENT ON TABLE processed.muestra_test_x IS
  'Muestra congelada para el test ciego del modelo de X (guía v23). '
  'NO alimenta gold_dataset ni validaciones_manuales. '
  '900 mensajes estratificados por prioridad (300 alta/media/baja) + 60 refuerzo. '
  'Periodo: 2026-10-19 a 2026-12-07 (7 semanas completas). Anotadores: Ciedes, Cifal, Cppa.';

COMMENT ON TABLE processed.anotacion_test_x IS
  'Anotaciones del test ciego del modelo de X (guía v23, destinatario obligatorio con ODIO). '
  'NUNCA se suma a gold_dataset ni a validaciones_manuales. '
  'Doble anotación en 100 mensajes por estrato; tercera si hay desacuerdo.';

COMMIT;
