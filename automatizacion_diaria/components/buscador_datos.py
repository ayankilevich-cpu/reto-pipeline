"""Consultas y nombres públicos del buscador."""

from datetime import date

import pandas as pd
import streamlit as st

from components.chart_style import INT_LABEL
from components.constants import _expand_platforms
from components.db_helpers import _pooled_conn
from components.medios import _catalogo_buscador


@st.cache_data(ttl=86400, show_spinner=False)
def load_medios_con_datos() -> int:
    """Cuenta los medios con mensajes con la misma agrupación que el Buscador."""
    catalogo = _catalogo_buscador()
    with _pooled_conn() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT COUNT(DISTINCT COALESCE(p.medio, p.fuente))
            FROM unnest(%s::text[], %s::text[]) AS p(fuente, medio)
            JOIN processed.mensajes AS m ON m.source_media = p.fuente
        """, (list(catalogo), list(catalogo.values())))
        return cur.fetchone()[0]


def _filtros_sql(termino, plataforma, categoria, fecha_desde, fecha_hasta):
    literal = termino.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    condiciones = [
        r"m.content_original ILIKE %(patron)s ESCAPE '\'",
        "m.source_media = ANY(%(fuentes)s)",
    ]
    campos = {"patron": f"%{literal}%"}
    if plataforma:
        condiciones.append("m.platform = ANY(%(plataformas)s)")
        campos["plataformas"] = _expand_platforms([plataforma])
    if fecha_desde:
        condiciones.append("m.created_at >= (%(desde)s::date::timestamp AT TIME ZONE 'Europe/Madrid')")
        campos["desde"] = fecha_desde
    if fecha_hasta:
        condiciones.append("m.created_at < ((%(hasta)s::date + 1)::timestamp AT TIME ZONE 'Europe/Madrid')")
        campos["hasta"] = fecha_hasta
    categoria_sql = ""
    if categoria:
        categoria_sql = "AND e.categoria_odio_pred = %(categoria)s AND e.clasificacion_principal IS NOT NULL"
        campos["categoria"] = categoria
    return " AND ".join(condiciones), categoria_sql, campos


# La versión más reciente de la etiqueta representa al mensaje una sola vez.
_CLASIFICACION = """
    LEFT JOIN LATERAL (
        SELECT clasificacion_principal, categoria_odio_pred, intensidad_pred, resumen_motivo
        FROM processed.etiquetas_llm
        WHERE message_uuid = m.message_uuid
        ORDER BY etiquetado_date DESC NULLS LAST, llm_version DESC
        LIMIT 1
    ) e ON TRUE
"""
# Las comprobaciones devuelven como máximo una fila por mensaje, aunque haya
# varias puntuaciones o validaciones almacenadas.
_SENALES_ODIO = f"""
    {_CLASIFICACION}
    LEFT JOIN LATERAL (
        SELECT true AS odio
        FROM processed.gold_dataset
        WHERE message_uuid = m.message_uuid AND y_odio_bin = 1
        LIMIT 1
    ) g ON TRUE
    LEFT JOIN LATERAL (
        SELECT true AS alta
        FROM processed.scores
        WHERE m.platform IN ('x', 'twitter')
          AND message_uuid = m.message_uuid AND priority = 'alta'
        LIMIT 1
    ) s ON TRUE
    CROSS JOIN LATERAL (
        SELECT (e.clasificacion_principal = 'ODIO') IS TRUE AS ia,
               g.odio IS TRUE AS gold,
               s.alta IS TRUE AS prefiltro_x,
               (m.platform = 'youtube' AND m.relevante_llm = 'SI') IS TRUE AS filtro_youtube
    ) senal
"""
_POSIBLE_ODIO = "(senal.ia OR senal.gold OR senal.prefiltro_x OR senal.filtro_youtube)"
_ORDEN_RECIENTES = "ORDER BY m.created_at DESC NULLS LAST, m.message_uuid DESC"


@st.cache_data(ttl=3600, max_entries=50, show_spinner=False)
def _load_buscador_agregados(
    termino: str, plataforma: str | None, categoria: str | None,
    fecha_desde: date | None, fecha_hasta: date | None,
    *, solo_posible_odio: bool = False,
) -> dict:
    """Agrega todos los resultados en PostgreSQL. Los medios salen con etiqueta pública."""
    where, categoria_sql, params = _filtros_sql(termino, plataforma, categoria, fecha_desde, fecha_hasta)
    medios = _catalogo_buscador()
    params.update(fuentes=list(medios), nombres=list(medios.values()),
                  intensidades=list(INT_LABEL),
                  solo_posible_odio=solo_posible_odio)
    sql = f"""
        WITH medios_publicos AS (
            SELECT * FROM unnest(%(fuentes)s::text[], %(nombres)s::text[]) AS t(fuente, medio)
        ), coincidencias AS MATERIALIZED (
            SELECT m.source_media, p.medio, m.created_at,
                   CASE WHEN m.platform = 'twitter' THEN 'x' ELSE COALESCE(m.platform, 'otra') END AS plataforma,
                   date_trunc('week', m.created_at AT TIME ZONE 'Europe/Madrid')::date AS semana,
                   e.clasificacion_principal, e.categoria_odio_pred, e.intensidad_pred,
                   senal.ia, senal.gold, senal.prefiltro_x, senal.filtro_youtube,
                   {_POSIBLE_ODIO} AS posible_odio
            FROM (
                SELECT m.message_uuid, m.source_media, m.created_at, m.platform, m.relevante_llm
                FROM processed.mensajes m
                WHERE {where}
            ) m
            JOIN medios_publicos p ON p.fuente = m.source_media
            {_SENALES_ODIO}
            WHERE TRUE
            {categoria_sql}
        ), seleccion AS (
            SELECT * FROM coincidencias WHERE NOT %(solo_posible_odio)s OR posible_odio
        ), por_plataforma AS (
            SELECT plataforma,
                   count(*) FILTER (WHERE NOT %(solo_posible_odio)s OR posible_odio) AS n,
                   count(*) FILTER (WHERE posible_odio) AS n_posible_odio
            FROM coincidencias GROUP BY plataforma
        ), por_semana AS (
            SELECT semana, count(*) AS n FROM seleccion WHERE semana IS NOT NULL GROUP BY semana
        ), por_medio AS (
            SELECT COALESCE(medio, CASE plataforma
                       WHEN 'x' THEN 'Otras conversaciones en X'
                       WHEN 'youtube' THEN 'Otras conversaciones en YouTube'
                       ELSE 'Otras conversaciones'
                   END) AS medio, plataforma, count(*) AS n
            FROM seleccion
            GROUP BY COALESCE(medio, source_media), medio, plataforma
        ), por_clasificacion AS (
            SELECT clasificacion_principal, count(*) AS n
            FROM seleccion WHERE clasificacion_principal IS NOT NULL GROUP BY clasificacion_principal
        ), por_categoria AS (
            SELECT categoria_odio_pred, count(*) AS n FROM seleccion
            WHERE clasificacion_principal = 'ODIO' AND categoria_odio_pred IS NOT NULL
            GROUP BY categoria_odio_pred
        )
        SELECT count(*) AS total,
               (SELECT count(*) FROM coincidencias) AS total_sin_posible_odio,
               count(*) FILTER (WHERE posible_odio) AS posible_odio,
               COALESCE((SELECT jsonb_object_agg(plataforma, n_posible_odio) FROM por_plataforma), '{{}}')
                   AS posible_odio_por_plataforma,
               jsonb_build_object(
                   'ia', count(*) FILTER (WHERE ia),
                   'gold', count(*) FILTER (WHERE gold),
                   'prefiltro_x', count(*) FILTER (WHERE prefiltro_x),
                   'filtro_youtube', count(*) FILTER (WHERE filtro_youtube)
               ) AS posible_odio_por_motivo,
               count(DISTINCT COALESCE(medio, source_media)) AS medios,
               min(created_at) AS primera_fecha,
               max(created_at) AS ultima_fecha,
               count(clasificacion_principal) AS clasificados,
               avg(intensidad_pred::numeric) FILTER (
                   WHERE clasificacion_principal = 'ODIO' AND intensidad_pred = ANY(%(intensidades)s)
               ) AS intensidad,
               100.0 * count(*) FILTER (WHERE clasificacion_principal IS NOT NULL AND plataforma = 'youtube')
                   / NULLIF(count(clasificacion_principal), 0) AS pct_youtube_clasificados,
               max(created_at) FILTER (WHERE clasificacion_principal IS NOT NULL) AS ultimo_clasificado,
               COALESCE((SELECT jsonb_object_agg(plataforma, n) FILTER (WHERE n > 0) FROM por_plataforma), '{{}}')
                   AS plataformas,
               COALESCE((SELECT jsonb_agg(p ORDER BY semana) FROM por_semana p), '[]') AS semanas,
               COALESCE((SELECT jsonb_agg(p ORDER BY n DESC, medio, plataforma) FROM por_medio p), '[]') AS por_medio,
               COALESCE((SELECT jsonb_object_agg(clasificacion_principal, n) FROM por_clasificacion), '{{}}') AS clasificaciones,
               COALESCE((SELECT jsonb_object_agg(categoria_odio_pred, n) FROM por_categoria), '{{}}') AS categorias
        FROM seleccion
    """
    with _pooled_conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return dict(zip((col.name for col in cur.description), cur.fetchone()))


@st.cache_data(ttl=3600, max_entries=50, show_spinner=False)
def _load_buscador_muestra(
    termino: str, plataforma: str | None, categoria: str | None,
    fecha_desde: date | None, fecha_hasta: date | None, limite: int = 5000,
    *, solo_posible_odio: bool = False,
) -> pd.DataFrame:
    """Recupera los mensajes más recientes con los mismos filtros que los agregados."""
    where, categoria_sql, params = _filtros_sql(termino, plataforma, categoria, fecha_desde, fecha_hasta)
    params.update(fuentes=list(_catalogo_buscador()), limite=limite, solo_posible_odio=solo_posible_odio)
    # Solo se puede limitar antes de los cruces si los filtros no necesitan sus datos.
    limite_sql = "LIMIT %(limite)s"
    preseleccion = f"{_ORDEN_RECIENTES} {limite_sql}" if not (categoria or solo_posible_odio) else ""
    with _pooled_conn() as conn:
        return pd.read_sql_query(
            f"""
            SELECT m.message_uuid, m.content_original, m.source_media, m.platform, m.created_at,
                   e.clasificacion_principal, e.categoria_odio_pred, e.intensidad_pred, e.resumen_motivo,
                   {_POSIBLE_ODIO} AS posible_odio
            FROM (
                SELECT m.message_uuid, m.content_original, m.source_media, m.platform, m.created_at, m.relevante_llm
                FROM processed.mensajes m
                WHERE {where}
                {preseleccion}
            ) m
            {_SENALES_ODIO}
            WHERE (NOT %(solo_posible_odio)s OR {_POSIBLE_ODIO})
            {categoria_sql}
            {_ORDEN_RECIENTES}
            {limite_sql}
            """,
            conn, params=params,
        )
