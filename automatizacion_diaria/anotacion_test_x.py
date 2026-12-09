"""Pestaña «Test modelo X» de Anotación y validación.

Módulo autocontenido para el test ciego de evaluación del modelo de X.
Anotadores: Ciedes, Cifal, Cppa (y admin para pruebas).
Guía: v23 (destinatario, categoría por destinatario).

NUNCA escribe en gold_dataset ni en validaciones_manuales.
La lógica de doble anotación y desacuerdo pide una tercera anotación cuando
dos anotadores discrepan en la clasificación o (ambos ODIO) en la categoría.
"""
from __future__ import annotations

import statistics
import time
from datetime import date
from typing import Any, Callable, ContextManager, Dict, List, Optional, Tuple

import pandas as pd
import streamlit as st

from components.anonimizacion import enmascarar_texto_ui, tabla_publica
from components.medios import medio_publico
from components.theme import marcar_scroll_mensaje, subheader_mensaje
from anotacion_t24 import (
    CATEGORIAS,
    COLECTIVOS,
    NARRATIVAS,
    INTENSIDAD_LABELS,
    TIPO_CRUCE,
    n_colectivos_reales,
    normalizar_anotacion as _normalizar_t24,
)

ConnFactory = Callable[[], ContextManager[Any]]

ANOTADORES_TEST: Tuple[str, ...] = ("Ciedes", "Cifal", "Cppa")
QUEUE_SIZE = 50
_CLASIF_OPCIONES = {"Odio": "ODIO", "No Odio": "NO_ODIO", "Dudoso": "DUDOSO"}


# ============================================================
# Lógica pura (testeable sin Streamlit ni base de datos)
# ============================================================

def validar_anotacion_test(
    clasificacion: Optional[str],
    colectivos: List[str],
    tipo_cruce: Optional[str],
    categoria: Optional[str],
    intensidad: Optional[int],
    destinatario: Optional[str],
) -> List[str]:
    """Reglas de validación T2.4 + destinatario obligatorio con ODIO."""
    errores: List[str] = []
    if clasificacion not in ("ODIO", "NO_ODIO", "DUDOSO"):
        errores.append("Elegí una clasificación: Odio, No Odio o Dudoso.")
        return errores
    if clasificacion == "ODIO":
        if not (destinatario or "").strip():
            errores.append("Con **Odio**, indicá el destinatario de la agresión.")
        if not colectivos:
            errores.append(
                "Con **Odio**, marcá al menos un colectivo "
                "(o «Persona concreta, sin colectivo identificable»)."
            )
        if not categoria:
            errores.append("Con **Odio**, elegí la categoría principal.")
        if intensidad not in (1, 2, 3):
            errores.append("Con **Odio**, elegí la intensidad.")
    if n_colectivos_reales(colectivos) >= 2 and tipo_cruce not in TIPO_CRUCE:
        errores.append("Marcaste 2 o más colectivos: indicá el **tipo de cruce** (combinado o acumulado).")
    return errores


def normalizar_anotacion_test(
    clasificacion: str,
    destinatario: Optional[str],
    colectivos: List[str],
    insulto_generico: bool,
    tipo_cruce: Optional[str],
    categoria: Optional[str],
    intensidad: Optional[int],
    narrativas: List[str],
    humor: bool,
    observaciones: Optional[str],
) -> Dict[str, Any]:
    """Como normalizar_anotacion de T2.4 pero:
    - colectivos se conservan también con NO_ODIO (guía v23 paso 5)
    - añade campo destinatario
    """
    es_odio = clasificacion == "ODIO"
    # En v23 los colectivos se marcan con cualquier clasificación
    cols = [c for c in colectivos if c in COLECTIVOS]
    cruce = tipo_cruce if (n_colectivos_reales(cols) >= 2 and tipo_cruce in TIPO_CRUCE) else None
    return {
        "clasificacion": clasificacion,
        "destinatario": (destinatario or "").strip() or None,
        "colectivos": cols,
        "insulto_identitario_generico": bool(insulto_generico),
        "tipo_cruce": cruce,
        "categoria_principal": categoria if es_odio else None,
        "intensidad": int(intensidad) if (es_odio and intensidad) else None,
        "narrativas": [n for n in narrativas if n in NARRATIVAS] if es_odio else [],
        "humor_flag": bool(humor) if es_odio else False,
        "observaciones": (observaciones or "").strip() or None,
    }


def anotaciones_requeridas(doble: bool, anotaciones: List[Dict[str, Any]]) -> int:
    """Cuántas anotaciones necesita este mensaje en total.

    - no doble: 1
    - doble, < 2 hechas: 2
    - doble, 2 hechas, coinciden en clasificación (y en categoría si ambas ODIO): 2
    - doble, 2 hechas, discrepan en clasificación, o ambas ODIO con distinta categoría: 3
    """
    if not doble:
        return 1
    if len(anotaciones) < 2:
        return 2
    a1, a2 = anotaciones[0], anotaciones[1]
    if a1["clasificacion"] != a2["clasificacion"]:
        return 3
    if (a1["clasificacion"] == "ODIO" == a2["clasificacion"]
            and a1.get("categoria_principal") != a2.get("categoria_principal")):
        return 3
    return 2


def etiqueta_final(anotaciones: List[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Etiqueta de consenso a partir de 1, 2 o 3 anotaciones.

    - 1 anotación: esa misma (sin_mayoria_categoria=False).
    - 2 iguales en clasificación: la común (sin_mayoria_categoria=False).
    - 2 discrepan en clasificación: None.
    - 3 con mayoría en clasificación:
        * si también hay mayoría de categoría (≥2 iguales): la usa, sin_mayoria_categoria=False.
        * si hay mayoría ODIO pero las categorías son todas distintas:
          categoria_principal=None, sin_mayoria_categoria=True.
        * clasificación no ODIO: sin_mayoria_categoria=False.
    - 3 sin mayoría en clasificación (las 3 distintas): None.

    La intensidad final es la mediana de las intensidades de quienes dicen ODIO.
    """
    from collections import Counter

    n = len(anotaciones)
    if n == 0:
        return None
    if n == 1:
        result = dict(anotaciones[0])
        result.setdefault("sin_mayoria_categoria", False)
        return result

    clasifs = [a["clasificacion"] for a in anotaciones]

    if n == 2:
        if clasifs[0] != clasifs[1]:
            return None
        base = dict(anotaciones[0])
        base["sin_mayoria_categoria"] = False
        if base["clasificacion"] == "ODIO":
            intensidades = [a["intensidad"] for a in anotaciones if a.get("intensidad")]
            if intensidades:
                base["intensidad"] = int(statistics.median(intensidades))
        return base

    # n == 3
    cnt = Counter(clasifs)
    mayoria_clasif, freq = cnt.most_common(1)[0]
    if freq < 2:
        return None  # las 3 discrepan

    candidatas = [a for a in anotaciones if a["clasificacion"] == mayoria_clasif]
    result: Dict[str, Any] = {"clasificacion": mayoria_clasif, "sin_mayoria_categoria": False}

    if mayoria_clasif == "ODIO":
        cats = [a.get("categoria_principal") for a in candidatas]
        cnt_cat = Counter(cats)
        mejor_cat, freq_cat = cnt_cat.most_common(1)[0]
        if freq_cat >= 2:
            result["categoria_principal"] = mejor_cat
        else:
            # todas las categorías son distintas entre las que dicen ODIO
            result["categoria_principal"] = None
            result["sin_mayoria_categoria"] = True
        intensidades = [a["intensidad"] for a in anotaciones if a.get("intensidad")]
        result["intensidad"] = int(statistics.median(intensidades)) if intensidades else None
    else:
        result["categoria_principal"] = None
        result["intensidad"] = None

    for field in ("destinatario", "colectivos", "insulto_identitario_generico",
                  "tipo_cruce", "narrativas", "humor_flag", "observaciones"):
        result[field] = candidatas[0].get(field)

    return result


# ============================================================
# Base de datos
# ============================================================

def tablas_disponibles(conn_factory: ConnFactory) -> bool:
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(
            "SELECT to_regclass('processed.muestra_test_x') IS NOT NULL "
            "AND to_regclass('processed.anotacion_test_x') IS NOT NULL"
        )
        ok = bool(cur.fetchone()[0])
        cur.close()
    return ok


def cargar_cola(conn_factory: ConnFactory, annotator: str, limit: int = QUEUE_SIZE) -> pd.DataFrame:
    """Mensajes que este anotador no ha hecho y que aún necesitan anotaciones.

    Orden: primero los que esperan 3ª anotación, luego dobles incompletos, luego el resto.
    No expone estrato, prioridad, peso ni lo que respondieron otros anotadores.
    """
    sql = """
        SELECT s.message_uuid::text AS message_uuid,
               pm.platform, pm.content_original, pm.source_media, pm.url, pm.created_at
        FROM processed.muestra_test_x s
        JOIN processed.mensajes pm USING (message_uuid)
        LEFT JOIN (
            SELECT message_uuid,
                   COUNT(*) AS n_total,
                   BOOL_OR(annotator_id = %(ann)s)                AS ya_lo_hice,
                   BOOL_OR(clasificacion IS DISTINCT FROM
                       (SELECT a2.clasificacion
                        FROM processed.anotacion_test_x a2
                        WHERE a2.message_uuid = anotacion_test_x.message_uuid
                          AND a2.annotator_id != anotacion_test_x.annotator_id
                        LIMIT 1))                                 AS hay_discrepancia_clasif,
                   BOOL_OR(clasificacion = 'ODIO'
                       AND EXISTS (
                           SELECT 1 FROM processed.anotacion_test_x a2
                           WHERE a2.message_uuid = anotacion_test_x.message_uuid
                             AND a2.annotator_id != anotacion_test_x.annotator_id
                             AND a2.clasificacion = 'ODIO'
                             AND a2.categoria_principal IS DISTINCT FROM anotacion_test_x.categoria_principal
                       ))                                         AS hay_discrepancia_cat
            FROM processed.anotacion_test_x
            GROUP BY message_uuid
        ) a USING (message_uuid)
        WHERE NOT COALESCE(a.ya_lo_hice, FALSE)
          AND (
            -- necesita al menos 1
            (NOT s.doble_anotacion AND COALESCE(a.n_total, 0) < 1)
            OR
            -- doble: necesita 2 (o 3 si hay discrepancia)
            (s.doble_anotacion AND (
                COALESCE(a.n_total, 0) < 2
                OR (COALESCE(a.n_total, 0) = 2
                    AND (COALESCE(a.hay_discrepancia_clasif, FALSE)
                         OR COALESCE(a.hay_discrepancia_cat, FALSE)))
            ))
          )
        ORDER BY
            -- terceras anotaciones primero
            CASE WHEN s.doble_anotacion
                      AND COALESCE(a.n_total, 0) = 2
                      AND (COALESCE(a.hay_discrepancia_clasif, FALSE)
                           OR COALESCE(a.hay_discrepancia_cat, FALSE))
                 THEN 0
                 WHEN s.doble_anotacion AND COALESCE(a.n_total, 0) = 1 THEN 1
                 ELSE 2
            END,
            md5(s.message_uuid::text || %(ann)s)
        LIMIT %(lim)s
    """
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"ann": annotator, "lim": int(limit)})
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        cur.close()
    return pd.DataFrame(rows, columns=cols)


def guardar_anotacion_test(
    conn_factory: ConnFactory,
    message_uuid: str,
    annotator: str,
    a: Dict[str, Any],
    segundos: Optional[int],
) -> bool:
    """INSERT/UPDATE en anotacion_test_x. NUNCA toca gold ni validaciones_manuales.

    Lanza ValueError si el anotador no está en ANOTADORES_TEST.
    """
    if annotator not in ANOTADORES_TEST:
        raise ValueError(
            f"'{annotator}' no está en ANOTADORES_TEST. "
            "Solo Ciedes, Cifal y Cppa pueden anotar en el test del modelo de X."
        )
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute("""
            INSERT INTO processed.anotacion_test_x
                (message_uuid, annotator_id, clasificacion, destinatario,
                 colectivos, insulto_identitario_generico, tipo_cruce,
                 categoria_principal, intensidad, narrativas, humor_flag,
                 observaciones, segundos_anotacion)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (message_uuid, annotator_id) DO UPDATE SET
                clasificacion                = EXCLUDED.clasificacion,
                destinatario                 = EXCLUDED.destinatario,
                colectivos                   = EXCLUDED.colectivos,
                insulto_identitario_generico = EXCLUDED.insulto_identitario_generico,
                tipo_cruce                   = EXCLUDED.tipo_cruce,
                categoria_principal          = EXCLUDED.categoria_principal,
                intensidad                   = EXCLUDED.intensidad,
                narrativas                   = EXCLUDED.narrativas,
                humor_flag                   = EXCLUDED.humor_flag,
                observaciones                = EXCLUDED.observaciones,
                segundos_anotacion           = EXCLUDED.segundos_anotacion,
                annotation_ts                = NOW()
        """, (
            message_uuid, annotator, a["clasificacion"], a["destinatario"],
            a["colectivos"], a["insulto_identitario_generico"], a["tipo_cruce"],
            a["categoria_principal"], a["intensidad"], a["narrativas"],
            a["humor_flag"], a["observaciones"], segundos,
        ))
        cur.close()
    return True


def cargar_progreso(conn_factory: ConnFactory, annotator: str) -> Dict[str, Any]:
    sql = """
        WITH ann AS (
            SELECT message_uuid, annotator_id, clasificacion, categoria_principal,
                   annotation_ts, segundos_anotacion
            FROM processed.anotacion_test_x
        ),
        por_msg AS (
            SELECT s.message_uuid, s.estrato, s.doble_anotacion,
                   COALESCE(a.n_total, 0) AS n_total,
                   COALESCE(a.hay_disc_clasif, FALSE) AS hay_disc_clasif,
                   COALESCE(a.hay_disc_cat, FALSE)    AS hay_disc_cat
            FROM processed.muestra_test_x s
            LEFT JOIN (
                SELECT message_uuid,
                       COUNT(*) AS n_total,
                       BOOL_OR(a1.clasificacion IS DISTINCT FROM a2.clasificacion) AS hay_disc_clasif,
                       BOOL_OR(a1.clasificacion = 'ODIO' AND a2.clasificacion = 'ODIO'
                               AND a1.categoria_principal IS DISTINCT FROM a2.categoria_principal
                       ) AS hay_disc_cat
                FROM ann a1
                JOIN ann a2 USING (message_uuid)
                WHERE a1.annotator_id < a2.annotator_id
                GROUP BY message_uuid
            ) a USING (message_uuid)
        ),
        req AS (
            SELECT estrato,
                   COUNT(*)                                                           AS total,
                   COUNT(*) FILTER (WHERE
                       (NOT doble_anotacion AND n_total >= 1)
                       OR (doble_anotacion AND n_total >= 2
                           AND NOT (hay_disc_clasif OR hay_disc_cat))
                       OR (doble_anotacion AND n_total >= 3)
                   )                                                                  AS completos,
                   COUNT(*) FILTER (WHERE doble_anotacion)                            AS total_doble,
                   COUNT(*) FILTER (WHERE doble_anotacion AND n_total >= 2
                                     AND NOT (hay_disc_clasif OR hay_disc_cat))       AS doble_ok,
                   COUNT(*) FILTER (WHERE doble_anotacion AND n_total = 2
                                     AND (hay_disc_clasif OR hay_disc_cat))           AS terceras_pend
            FROM por_msg
            GROUP BY estrato
        )
        SELECT
            (SELECT COUNT(*) FROM ann WHERE annotator_id = %(ann)s)                              AS mias,
            (SELECT COUNT(*) FROM ann WHERE annotator_id = %(ann)s
               AND annotation_ts::date = CURRENT_DATE)                                           AS mias_hoy,
            (SELECT COUNT(*) FROM ann WHERE annotator_id = %(ann)s
               AND annotation_ts >= NOW() - INTERVAL '7 days')                                   AS mias_7d,
            (SELECT ROUND(AVG(segundos_anotacion))::int FROM ann WHERE annotator_id = %(ann)s)   AS seg_medios,
            SUM(total)         AS total_muestra,
            SUM(completos)     AS total_completos,
            SUM(total_doble)   AS total_doble,
            SUM(doble_ok)      AS doble_ok,
            SUM(terceras_pend) AS terceras_pend
        FROM req
    """
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(sql, {"ann": annotator})
        cols = [d[0] for d in cur.description]
        row = cur.fetchone()
        cur.close()
    return {c: (int(v) if v is not None else 0) for c, v in zip(cols, row)}


def cargar_avance_por_estrato(conn_factory: ConnFactory) -> pd.DataFrame:
    sql = """
        WITH ann AS (
            SELECT message_uuid, annotator_id, clasificacion, categoria_principal,
                   annotation_ts, segundos_anotacion
            FROM processed.anotacion_test_x
        ),
        por_msg AS (
            SELECT s.message_uuid, s.estrato, s.doble_anotacion,
                   COALESCE(cnt.n_total, 0) AS n_total,
                   COALESCE(disc.hay_disc_clasif, FALSE) AS hay_disc_clasif,
                   COALESCE(disc.hay_disc_cat,   FALSE)  AS hay_disc_cat
            FROM processed.muestra_test_x s
            LEFT JOIN (SELECT message_uuid, COUNT(*) AS n_total FROM ann GROUP BY message_uuid) cnt
                USING (message_uuid)
            LEFT JOIN (
                SELECT message_uuid,
                       BOOL_OR(a1.clasificacion IS DISTINCT FROM a2.clasificacion) AS hay_disc_clasif,
                       BOOL_OR(a1.clasificacion = 'ODIO' AND a2.clasificacion = 'ODIO'
                               AND a1.categoria_principal IS DISTINCT FROM a2.categoria_principal
                       ) AS hay_disc_cat
                FROM ann a1 JOIN ann a2 USING (message_uuid)
                WHERE a1.annotator_id < a2.annotator_id
                GROUP BY message_uuid
            ) disc USING (message_uuid)
        )
        SELECT estrato,
               COUNT(*) AS total,
               COUNT(*) FILTER (WHERE
                   (NOT doble_anotacion AND n_total >= 1)
                   OR (doble_anotacion AND n_total >= 2 AND NOT (hay_disc_clasif OR hay_disc_cat))
                   OR (doble_anotacion AND n_total >= 3)
               ) AS completos,
               COUNT(*) FILTER (WHERE doble_anotacion AND n_total >= 2
                                 AND NOT (hay_disc_clasif OR hay_disc_cat)) AS doble_ok,
               COUNT(*) FILTER (WHERE doble_anotacion AND n_total = 2
                                 AND (hay_disc_clasif OR hay_disc_cat))     AS terceras_pend
        FROM por_msg
        GROUP BY estrato
        ORDER BY estrato
    """
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        cur.close()
    return pd.DataFrame(rows, columns=cols)


def cargar_avance_por_anotador(conn_factory: ConnFactory) -> pd.DataFrame:
    sql = """
        SELECT annotator_id,
               COUNT(*)                                                              AS anotados,
               COUNT(*) FILTER (WHERE annotation_ts::date = CURRENT_DATE)            AS hoy,
               COUNT(*) FILTER (WHERE annotation_ts >= NOW() - INTERVAL '7 days')    AS ult_7d,
               COUNT(*) FILTER (WHERE clasificacion = 'ODIO')                        AS odio,
               ROUND(AVG(segundos_anotacion))::int                                   AS seg_medios,
               MAX(annotation_ts)                                                    AS ultima
        FROM processed.anotacion_test_x
        GROUP BY annotator_id
        ORDER BY anotados DESC
    """
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        cur.close()
    return pd.DataFrame(rows, columns=cols)


def descargar_estado_csv(conn_factory: ConnFactory) -> bytes:
    sql = """
        SELECT a.message_uuid, s.estrato, a.annotator_id,
               a.clasificacion, a.categoria_principal, a.intensidad,
               a.destinatario, a.annotation_ts
        FROM processed.anotacion_test_x a
        JOIN processed.muestra_test_x s USING (message_uuid)
        ORDER BY s.estrato, a.message_uuid, a.annotator_id
    """
    with conn_factory() as conn:
        cur = conn.cursor()
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        cur.close()
    return pd.DataFrame(rows, columns=cols).to_csv(index=False).encode("utf-8")


# ============================================================
# Interfaz
# ============================================================

_K_QUEUE   = "_testx_queue"
_K_CURRENT = "_testx_current_uuid"
_K_SKIPPED = "_testx_skipped"
_K_STATUS  = "_testx_last_status"
_K_START   = "_testx_start_ts"


def _invalidar_cola() -> None:
    for k in (_K_QUEUE, _K_CURRENT, _K_START):
        st.session_state.pop(k, None)


def _render_guia() -> None:
    with st.expander("📘 Guía v23 — leer antes de empezar", expanded=False):
        st.markdown(
            """
**1. Destinatario.** A quién se dirige la agresión. Si no hay agresión o no hay
destinatario identificable, es **NO_ODIO**.

**2. Criterios de clasificación:**

- **A.** Insulto que degrada a una persona concreta por un rasgo personal
  (edad, cuerpo, sexo, orientación, origen, salud) → **ODIO**.
- **B.** Estigmatización o deshumanización de un colectivo protegido, aunque no
  haya insulto explícito → **ODIO**.
- **C.** Agresión a una categoría política amplia (progres, fachas, rojos, zurdos,
  feministas, feminazis) → **NO_ODIO**, salvo incitación, deshumanización o
  atribución de un delito grave.
- **D.** Descalificación de la conducta de una persona (cobarde, traidor, corrupto,
  mentiroso) → **NO_ODIO**, salvo que ataque un rasgo personal (A) o deshumanice.
- **E.** Cita, contradiscurso o ironía que denuncia → **NO_ODIO**.

**DUDOSO** solo si no se puede determinar el destinatario o la intención.

**3. Categoría.** La decide el **destinatario principal**, no la palabra del insulto.
«Los zurdos son viejos enfermos» → ideológico-político. Si se critica a un político
y se menciona a un colectivo de forma instrumental, decide a quién se degrada.

**4. Intensidad:** 1 leve · 2 ofensivo · 3 hostil.

**5. Colectivo protegido.** Marcarlo siempre que se aluda a uno,
**aunque sea NO_ODIO** (diferencia con T2.4).
            """
        )


def _render_progreso(conn_factory: ConnFactory, annotator: str, es_admin: bool) -> None:
    try:
        p = cargar_progreso(conn_factory, annotator)
    except Exception as e:  # noqa: BLE001
        st.warning(f"No se pudo cargar el progreso: {type(e).__name__}")
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Mis anotaciones", p["mias"], help=f"Hoy: {p['mias_hoy']} · últimos 7 d: {p['mias_7d']}")
    total = p["total_muestra"] or 1
    pct = 100 * p["total_completos"] / total
    c2.metric("Test completado", f"{pct:.0f}%", help=f"{p['total_completos']} de {p['total_muestra']}")
    c3.metric("Dobles completas", f"{p['doble_ok']} / {p['total_doble']}")
    c4.metric("3ª anotación pendiente", p["terceras_pend"])
    st.progress(min(pct / 100, 1.0))

    if es_admin:
        _render_avance_admin(conn_factory)


def _render_avance_admin(conn_factory: ConnFactory) -> None:
    with st.expander("📊 Avance por estrato y anotador (solo admin)", expanded=True):
        try:
            df_est = tabla_publica(cargar_avance_por_estrato(conn_factory))
            df_ann = tabla_publica(cargar_avance_por_anotador(conn_factory))
        except Exception as e:  # noqa: BLE001
            st.caption(f"Avance no disponible: {type(e).__name__}")
            return

        st.markdown("**Por estrato**")
        st.dataframe(df_est, hide_index=True, use_container_width=True)

        st.markdown("**Por anotador**")
        st.dataframe(
            df_ann,
            hide_index=True,
            use_container_width=True,
            column_config={
                "ultima": st.column_config.DatetimeColumn("Última actividad", format="DD/MM/YYYY HH:mm"),
            },
        )

        try:
            csv = descargar_estado_csv(conn_factory)
            st.download_button(
                "Descargar estado completo (CSV)",
                csv,
                file_name=f"anotacion_test_x_{date.today().isoformat()}.csv",
                mime="text/csv",
                key="testx_estado_csv",
            )
        except Exception:
            pass


def _render_mensaje(msg: pd.Series, n_cola: int) -> None:
    subheader_mensaje(f"Mensaje a anotar  ({n_cola} en cola)", "testx")
    origen = msg.get("source_media")
    medio = medio_publico(origen, msg.get("platform"))
    col_msg, col_meta = st.columns([3, 1])
    with col_msg:
        st.text_area(
            "Texto del comentario",
            value=enmascarar_texto_ui(
                msg["content_original"],
                identificadores=(origen,) if origen != medio else (),
            ),
            height=140, disabled=True, label_visibility="collapsed",
        )
    with col_meta:
        plat = str(msg.get("platform") or "")
        st.markdown(f"**Plataforma:** {'X' if plat in ('x', 'twitter') else plat.capitalize()}")
        st.markdown(f"**Procedencia:** {medio}")
        fecha = msg.get("created_at")
        if fecha is not None and pd.notna(fecha):
            st.markdown(f"**Fecha:** {pd.to_datetime(fecha).strftime('%d/%m/%Y')}")


def render_anotacion_test_x(annotator: str, conn_factory: ConnFactory, es_admin: bool = False) -> None:
    """Punto de entrada de la pestaña.

    Solo Ciedes, Cifal y Cppa (ANOTADORES_TEST) pueden anotar.
    Admin y otros usuarios pueden ver la guía, el progreso y el CSV, pero no la cola.
    """
    es_anotador = annotator in ANOTADORES_TEST

    st.markdown(
        "Cola de anotación del **test ciego del modelo de X** (guía v23). "
        "Lo que se anote aquí **no entra al dataset de entrenamiento** ni al gold."
    )

    try:
        if not tablas_disponibles(conn_factory):
            st.info("La muestra del test todavía no está cargada en la base (falta la migración).")
            return
    except Exception as e:  # noqa: BLE001
        st.error(f"No se pudo conectar con la base: {type(e).__name__}")
        return

    _render_guia()
    _render_progreso(conn_factory, annotator, es_admin)
    st.divider()

    if not es_anotador:
        st.info(
            "Modo vista: solo Ciedes, Cifal y Cppa pueden anotar en este test."
        )
        return

    status = st.session_state.pop(_K_STATUS, None)
    if status:
        if status[0] == "ok":
            st.success(status[1])
        else:
            st.error(status[1])

    skipped = st.session_state.setdefault(_K_SKIPPED, set())

    def _cola_visible() -> pd.DataFrame:
        c: pd.DataFrame = st.session_state[_K_QUEUE]
        if not c.empty and skipped:
            c = c[~c["message_uuid"].isin(skipped)]
        return c

    if _K_QUEUE not in st.session_state or _cola_visible().empty:
        try:
            st.session_state[_K_QUEUE] = cargar_cola(
                conn_factory, annotator, limit=QUEUE_SIZE + len(skipped)
            )
        except Exception as e:  # noqa: BLE001
            st.error(f"No se pudo cargar la cola: {type(e).__name__}")
            return

    cola = _cola_visible()

    if cola.empty:
        st.success("¡No te quedan mensajes pendientes en el test del modelo de X! Gracias.")
        if skipped and st.button("Volver a mostrar los que salté", key="testx_reset_skipped"):
            st.session_state[_K_SKIPPED] = set()
            _invalidar_cola()
            st.rerun()
        return

    current = st.session_state.get(_K_CURRENT)
    if current not in set(cola["message_uuid"]):
        current = str(cola.iloc[0]["message_uuid"])
        st.session_state[_K_CURRENT] = current
        st.session_state[_K_START] = time.time()
    msg = cola[cola["message_uuid"] == current].iloc[0]

    _render_mensaje(msg, len(cola))
    st.divider()

    fk = f"testx_{current}"

    st.markdown("**1 · ¿Contiene discurso de odio?**")
    clasif_lbl = st.radio(
        "Clasificación", list(_CLASIF_OPCIONES), horizontal=True, index=None,
        key=f"{fk}_clasif", label_visibility="collapsed",
    )
    clasif = _CLASIF_OPCIONES.get(clasif_lbl) if clasif_lbl else None
    es_odio = clasif == "ODIO"

    destinatario: Optional[str] = None
    if es_odio:
        destinatario = st.text_input(
            "**Destinatario** — ¿a quién se dirige la agresión?",
            key=f"{fk}_dest",
            placeholder="p.ej. «personas migrantes», «políticos de izquierda», «nombre propio»",
        )

    st.markdown("**2 · Colectivos** (marcá todos los que correspondan, aunque sea NO_ODIO)")
    cols_ui = st.columns(2)
    colectivos: List[str] = []
    for i, (code, label) in enumerate(COLECTIVOS.items()):
        if cols_ui[i % 2].checkbox(label, key=f"{fk}_col_{code}"):
            colectivos.append(code)

    st.markdown("**3 · Insulto identitario genérico**")
    insulto = st.checkbox(
        "Usa un insulto ligado a una identidad («puta», «maricón»…) contra alguien "
        "que NO es atacado por esa identidad",
        key=f"{fk}_insulto",
    )

    tipo_cruce: Optional[str] = None
    if n_colectivos_reales(colectivos) >= 2:
        st.markdown("**4 · Tipo de cruce entre colectivos**")
        tipo_cruce = st.radio(
            "Tipo de cruce", list(TIPO_CRUCE), format_func=lambda x: TIPO_CRUCE[x],
            index=None, key=f"{fk}_cruce", label_visibility="collapsed",
        )

    categoria: Optional[str] = None
    intensidad: Optional[int] = None
    narrativas: List[str] = []
    humor = False

    if es_odio:
        st.markdown("**5 · Categoría principal**")
        categoria = st.selectbox(
            "Categoría", list(CATEGORIAS), format_func=lambda x: CATEGORIAS[x],
            index=None, key=f"{fk}_cat", label_visibility="collapsed",
            placeholder="Elegí la categoría principal",
        )
        st.markdown("**6 · Intensidad**")
        int_lbl = st.radio(
            "Intensidad", list(INTENSIDAD_LABELS), horizontal=True, index=None,
            key=f"{fk}_int", label_visibility="collapsed",
            help="1 Leve · 2 Ofensivo · 3 Hostil",
        )
        intensidad = INTENSIDAD_LABELS.get(int_lbl) if int_lbl else None
        st.markdown("**7 · Narrativas** (opcional)")
        narrativas = st.multiselect(
            "Narrativas", list(NARRATIVAS), format_func=lambda x: NARRATIVAS[x],
            key=f"{fk}_narr", label_visibility="collapsed",
            placeholder="Elegí una o varias (opcional)",
        )
        humor = st.checkbox("Usa humor, ironía o sarcasmo", key=f"{fk}_humor")

    observaciones = st.text_input("Observaciones (opcional)", key=f"{fk}_obs")

    c_save, c_skip = st.columns(2)
    guardar = c_save.button("Guardar y siguiente", type="primary", width="stretch", key=f"{fk}_save")
    saltar  = c_skip.button("Saltar", width="stretch", key=f"{fk}_skip")

    if saltar:
        skipped.add(current)
        st.session_state.pop(_K_CURRENT, None)
        marcar_scroll_mensaje("testx")
        st.rerun()

    if guardar:
        errores = validar_anotacion_test(clasif, colectivos, tipo_cruce, categoria, intensidad, destinatario)
        if errores:
            for e in errores:
                st.error(e)
            return
        a = normalizar_anotacion_test(
            clasif, destinatario, colectivos, insulto, tipo_cruce,
            categoria, intensidad, narrativas, humor, observaciones,
        )
        inicio = st.session_state.get(_K_START)
        segundos = int(time.time() - inicio) if inicio else None
        try:
            guardar_anotacion_test(conn_factory, current, annotator, a, segundos)
        except Exception as e:  # noqa: BLE001
            st.session_state[_K_STATUS] = ("error", f"Error al guardar: {e}")
            st.rerun()
            return
        st.session_state[_K_STATUS] = ("ok", f"Anotación guardada ({current[:8]}).")
        st.session_state[_K_QUEUE] = st.session_state[_K_QUEUE][
            st.session_state[_K_QUEUE]["message_uuid"] != current
        ]
        st.session_state.pop(_K_CURRENT, None)
        try:
            st.cache_data.clear()
        except Exception:
            pass
        marcar_scroll_mensaje("testx")
        st.rerun()
