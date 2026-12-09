-- ============================================================
-- Carga de la muestra del test del modelo de X en processed.muestra_test_x
-- Ejecutar UNA vez en Neon, después de aplicar 20261215_test_modelo_x.sql.
-- Reproducible: md5 con semilla 'TESTX'. Idempotente: ON CONFLICT DO NOTHING.
-- ============================================================

BEGIN;

-- ---- Estratos alta, media, baja (300 por prioridad, proporcional por semana) ----
INSERT INTO processed.muestra_test_x
       (message_uuid, estrato, semana, n_universo_estrato, peso, doble_anotacion)
WITH last_score AS (
    SELECT DISTINCT ON (message_uuid) message_uuid, priority
    FROM processed.scores
    ORDER BY message_uuid, score_date DESC NULLS LAST
),
universo AS (
    SELECT DISTINCT ON (md5(lower(pm.content_original)))
           pm.message_uuid,
           ls.priority,
           date_trunc('week', pm.created_at)::date AS semana
    FROM processed.mensajes pm
    JOIN last_score ls USING (message_uuid)
    WHERE pm.platform IN ('x','twitter')
      AND pm.created_at >= '2026-10-19'
      AND pm.created_at <  '2026-12-07'
      AND length(pm.content_original) >= 15
      AND ls.priority IN ('alta','media','baja')
      AND NOT EXISTS (SELECT 1 FROM processed.gold_dataset g WHERE g.message_uuid = pm.message_uuid)
      AND NOT EXISTS (SELECT 1 FROM processed.validaciones_manuales v WHERE v.message_uuid = pm.message_uuid)
      AND NOT EXISTS (SELECT 1 FROM processed.muestra_t24 mt WHERE mt.message_uuid = pm.message_uuid)
    ORDER BY md5(lower(pm.content_original)), pm.message_uuid
),
n_por_prioridad AS (
    SELECT priority, COUNT(*) AS n_prioridad FROM universo GROUP BY priority
),
n_por_semana AS (
    SELECT priority, semana, COUNT(*) AS n_semana FROM universo GROUP BY priority, semana
),
cuotas AS (
    SELECT u.message_uuid,
           u.priority,
           u.semana,
           np.n_prioridad,
           ns.n_semana,
           CEIL(300.0 * ns.n_semana / np.n_prioridad) AS cuota_semana,
           ROW_NUMBER() OVER (
               PARTITION BY u.priority, u.semana
               ORDER BY md5(u.message_uuid::text || 'TESTX')
           ) AS rn_semana
    FROM universo u
    JOIN n_por_prioridad np USING (priority)
    JOIN n_por_semana ns    USING (priority, semana)
),
pre_muestra AS (
    SELECT message_uuid, priority, semana, n_prioridad
    FROM cuotas
    WHERE rn_semana <= cuota_semana
),
recortada AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY priority
               ORDER BY md5(message_uuid::text || 'TESTX')
           ) AS rn_final
    FROM pre_muestra
),
muestra_300 AS (
    SELECT message_uuid, priority, semana, n_prioridad
    FROM recortada
    WHERE rn_final <= 300
),
con_doble AS (
    SELECT message_uuid, priority, semana, n_prioridad,
           ROW_NUMBER() OVER (
               PARTITION BY priority
               ORDER BY md5(message_uuid::text || 'TESTX-doble')
           ) AS rn_doble
    FROM muestra_300
)
SELECT message_uuid,
       priority                     AS estrato,
       semana,
       n_prioridad                  AS n_universo_estrato,
       ROUND(n_prioridad::numeric / 300, 4) AS peso,
       (rn_doble <= 100)            AS doble_anotacion
FROM con_doble
ON CONFLICT (message_uuid) DO NOTHING;

-- ---- Estrato refuerzo ----
INSERT INTO processed.muestra_test_x
       (message_uuid, estrato, semana, n_universo_estrato, peso, doble_anotacion)
WITH last_score AS (
    SELECT DISTINCT ON (message_uuid) message_uuid, priority
    FROM processed.scores
    ORDER BY message_uuid, score_date DESC NULLS LAST
),
last_etiqueta AS (
    SELECT DISTINCT ON (message_uuid) message_uuid, categoria_odio_pred
    FROM processed.etiquetas_llm
    ORDER BY message_uuid, llm_version DESC
),
universo_alta AS (
    SELECT DISTINCT ON (md5(lower(pm.content_original)))
           pm.message_uuid,
           date_trunc('week', pm.created_at)::date AS semana
    FROM processed.mensajes pm
    JOIN last_score ls USING (message_uuid)
    WHERE pm.platform IN ('x','twitter')
      AND pm.created_at >= '2026-10-19'
      AND pm.created_at <  '2026-12-07'
      AND length(pm.content_original) >= 15
      AND ls.priority = 'alta'
      AND NOT EXISTS (SELECT 1 FROM processed.gold_dataset g WHERE g.message_uuid = pm.message_uuid)
      AND NOT EXISTS (SELECT 1 FROM processed.validaciones_manuales v WHERE v.message_uuid = pm.message_uuid)
      AND NOT EXISTS (SELECT 1 FROM processed.muestra_t24 mt WHERE mt.message_uuid = pm.message_uuid)
    ORDER BY md5(lower(pm.content_original)), pm.message_uuid
),
candidatos AS (
    SELECT u.message_uuid, u.semana, e.categoria_odio_pred
    FROM universo_alta u
    JOIN last_etiqueta e USING (message_uuid)
    WHERE e.categoria_odio_pred IN (
        'odio_genero_identidad_orientacion',
        'odio_personal_generacional'
    )
      AND NOT EXISTS (SELECT 1 FROM processed.muestra_test_x mx WHERE mx.message_uuid = u.message_uuid)
),
ranked AS (
    SELECT message_uuid, semana, categoria_odio_pred,
           ROW_NUMBER() OVER (
               PARTITION BY categoria_odio_pred
               ORDER BY md5(message_uuid::text || 'TESTX-REF')
           ) AS rn
    FROM candidatos
)
SELECT message_uuid,
       'refuerzo'  AS estrato,
       semana,
       NULL        AS n_universo_estrato,
       NULL        AS peso,
       FALSE       AS doble_anotacion
FROM ranked
WHERE rn <= 30
ON CONFLICT (message_uuid) DO NOTHING;

COMMIT;

-- ---- Verificación ----
SELECT estrato,
       COUNT(*)                                       AS n,
       COUNT(*) FILTER (WHERE doble_anotacion)        AS n_doble,
       MIN(semana)                                    AS primera_semana,
       MAX(semana)                                    AS ultima_semana
FROM processed.muestra_test_x
GROUP BY estrato
ORDER BY estrato;

-- Ningún mensaje en gold ni en muestra_t24
SELECT COUNT(*) AS en_gold
FROM processed.muestra_test_x mx
WHERE EXISTS (SELECT 1 FROM processed.gold_dataset g WHERE g.message_uuid = mx.message_uuid);

SELECT COUNT(*) AS en_muestra_t24
FROM processed.muestra_test_x mx
WHERE EXISTS (SELECT 1 FROM processed.muestra_t24 mt WHERE mt.message_uuid = mx.message_uuid);
