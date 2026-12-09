"""Exporta el lote de calibración ronda 2 (50 mensajes de X, solo lectura).

Distribución fija: 25 alta, 15 media, 10 baja.
Universo: mismo que muestra_test_x (created_at 2026-10-19 → 2026-12-07),
excluyendo los mensajes ya incluidos en processed.muestra_test_x.

Si muestra_test_x no existe o está vacía, el script se detiene con un mensaje
claro sin escribir ningún CSV.

Salida:
  Reto - CIEDES/calibracion_ronda2_lote.csv   — n, message_uuid, texto
  Reto - CIEDES/calibracion_ronda2_clave.csv  — n, message_uuid, priority,
                                                   clasificacion_ia, categoria_ia
"""
from __future__ import annotations

import csv
import os
import re
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import psycopg2
from dotenv import load_dotenv

load_dotenv(_HERE / ".env")

DB_URL = (
    f"postgresql://{os.environ['DB_USER']}:{os.environ['DB_PASSWORD']}"
    f"@{os.environ['DB_HOST']}:{os.environ.get('DB_PORT', 5432)}"
    f"/{os.environ['DB_NAME']}?sslmode={os.environ.get('DB_SSLMODE', 'require')}"
)

DESTINO = Path(__file__).resolve().parents[2] / "Reto - CIEDES"
SEMILLA = "CAL2"

# Cuotas por prioridad (total = 50)
CUOTAS: dict[str, int] = {"alta": 25, "media": 15, "baja": 10}

SQL = """
WITH last_score AS (
    SELECT DISTINCT ON (message_uuid) message_uuid, priority
    FROM processed.scores
    ORDER BY message_uuid, score_date DESC NULLS LAST
),
last_etiqueta AS (
    SELECT DISTINCT ON (message_uuid) message_uuid,
           clasificacion_principal AS clasificacion_ia,
           categoria_odio_pred     AS categoria_ia
    FROM processed.etiquetas_llm
    ORDER BY message_uuid, llm_version DESC
),
universo AS (
    SELECT DISTINCT ON (md5(lower(pm.content_original)))
           pm.message_uuid,
           pm.content_original,
           ls.priority,
           COALESCE(le.clasificacion_ia, '') AS clasificacion_ia,
           COALESCE(le.categoria_ia,     '') AS categoria_ia
    FROM processed.mensajes pm
    JOIN last_score ls USING (message_uuid)
    LEFT JOIN last_etiqueta le USING (message_uuid)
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
sin_muestra AS (
    SELECT u.*
    FROM universo u
    WHERE NOT EXISTS (
        SELECT 1 FROM processed.muestra_test_x mx
        WHERE mx.message_uuid = u.message_uuid
    )
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY priority
               ORDER BY md5(message_uuid::text || %(semilla)s)
           ) AS rn
    FROM sin_muestra
)
SELECT message_uuid::text, content_original, priority, clasificacion_ia, categoria_ia
FROM ranked
WHERE (priority = 'alta'  AND rn <= %(n_alta)s)
   OR (priority = 'media' AND rn <= %(n_media)s)
   OR (priority = 'baja'  AND rn <= %(n_baja)s)
ORDER BY priority, rn
"""


def _mask(text: str) -> str:
    return re.sub(r"@\w+", "@.......", text)


def main() -> None:
    conn = psycopg2.connect(DB_URL)
    cur = conn.cursor()

    # Comprobar que muestra_test_x existe y tiene filas
    cur.execute("SELECT to_regclass('processed.muestra_test_x') IS NOT NULL")
    tabla_existe = bool(cur.fetchone()[0])
    if not tabla_existe:
        cur.close()
        conn.close()
        print("ERROR: muestra_test_x no existe. Carga primero la muestra del test.")
        sys.exit(1)

    cur.execute("SELECT COUNT(*) FROM processed.muestra_test_x")
    n_muestra = cur.fetchone()[0]
    if n_muestra == 0:
        cur.close()
        conn.close()
        print("ERROR: muestra_test_x está vacía. Carga primero la muestra del test.")
        sys.exit(1)

    cur.execute(SQL, {
        "semilla": SEMILLA,
        "n_alta":  CUOTAS["alta"],
        "n_media": CUOTAS["media"],
        "n_baja":  CUOTAS["baja"],
    })
    rows = cur.fetchall()
    cur.close()
    conn.close()

    DESTINO.mkdir(parents=True, exist_ok=True)
    lote_path  = DESTINO / "calibracion_ronda2_lote.csv"
    clave_path = DESTINO / "calibracion_ronda2_clave.csv"

    with open(lote_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["n", "message_uuid", "texto"])
        for i, (uuid, content, *_) in enumerate(rows, 1):
            w.writerow([i, uuid, _mask(content)])

    with open(clave_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["n", "message_uuid", "priority", "clasificacion_ia", "categoria_ia"])
        for i, (uuid, _, priority, clasif_ia, cat_ia) in enumerate(rows, 1):
            w.writerow([i, uuid, priority, clasif_ia or "", cat_ia or ""])

    from collections import Counter
    cnt = Counter(r[2] for r in rows)
    print(f"Lote exportado: {len(rows)} mensajes")
    print(f"  {lote_path}")
    print(f"  {clave_path}")
    for p in ("alta", "media", "baja"):
        print(f"  priority={p}: {cnt.get(p, 0)}")


if __name__ == "__main__":
    main()
