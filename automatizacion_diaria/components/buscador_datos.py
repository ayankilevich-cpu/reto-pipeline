"""Consultas y nombres públicos del buscador."""

from datetime import date
import re

import pandas as pd
import streamlit as st

from components.chart_style import INT_LABEL
from components.constants import _expand_platforms
from components.db_helpers import _load_valid_media_map, _pooled_conn, _public_medio_label

_MEDIOS_PENDIENTES_MAPA = {
    # TODO: Conciliar en medios_validos.json estas claves exactas del buscador anterior.
    '8Directo_',
    'CordobaBN',
    'EstrechoDigital',
    'LosBarriosHoy',
    'europapress',
    'motrildigital',
}
MEDIO_SIN_NOMBRE = "Medio monitorizado"


@st.cache_data(ttl=3600, show_spinner=False)
def _catalogo_buscador() -> dict[str, str | None]:
    nombres, cuentas = _load_valid_media_map()
    alias = {k.lstrip("@").casefold(): k for k in cuentas}
    return {
        fuente: _public_medio_label(fuente)
        or _public_medio_label(alias.get(fuente.lstrip("@").casefold()))
        for fuente in sorted(nombres | cuentas.keys() | _MEDIOS_PENDIENTES_MAPA)
    }


@st.cache_resource(ttl=3600, show_spinner=False)
def _patron_cuentas_medios() -> re.Pattern:
    _, cuentas = _load_valid_media_map()
    identificadores = {k.lstrip("@") for k in cuentas.keys() | _MEDIOS_PENDIENTES_MAPA}
    opciones = [re.escape(k) for k in sorted(identificadores, key=lambda k: (-len(k), k))
                if re.fullmatch(r"(?=.*\w)[\w.-]+", k)]
    return re.compile(r"(?<![\w@])(?:" + "|".join(opciones) + r")(?!\w)", re.IGNORECASE)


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
        categoria_sql = "WHERE e.categoria_odio_pred = %(categoria)s AND e.clasificacion_principal IS NOT NULL"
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
_ORDEN_RECIENTES = "ORDER BY m.created_at DESC NULLS LAST, m.message_uuid DESC"


@st.cache_data(ttl=3600, max_entries=50, show_spinner=False)
def _load_buscador_agregados(
    termino: str, plataforma: str | None, categoria: str | None,
    fecha_desde: date | None, fecha_hasta: date | None,
) -> dict:
    """Agrega todos los resultados en PostgreSQL. Los medios salen con etiqueta pública."""
    where, categoria_sql, params = _filtros_sql(termino, plataforma, categoria, fecha_desde, fecha_hasta)
    medios = _catalogo_buscador()
    params.update(fuentes=list(medios), nombres=list(medios.values()),
                  intensidades=list(INT_LABEL), medio_sin_nombre=MEDIO_SIN_NOMBRE)
    sql = f"""
        WITH medios_publicos AS (
            SELECT * FROM unnest(%(fuentes)s::text[], %(nombres)s::text[]) AS t(fuente, medio)
        ), coincidencias AS MATERIALIZED (
            SELECT m.source_media, p.medio, m.created_at,
                   CASE WHEN m.platform = 'twitter' THEN 'x' ELSE COALESCE(m.platform, 'otra') END AS plataforma,
                   date_trunc('week', m.created_at AT TIME ZONE 'Europe/Madrid')::date AS semana,
                   e.clasificacion_principal, e.categoria_odio_pred, e.intensidad_pred
            FROM (
                SELECT m.message_uuid, m.source_media, m.created_at, m.platform
                FROM processed.mensajes m
                WHERE {where}
            ) m
            JOIN medios_publicos p ON p.fuente = m.source_media
            {_CLASIFICACION}
            {categoria_sql}
        ), por_plataforma AS (
            SELECT plataforma, count(*) AS n FROM coincidencias GROUP BY plataforma
        ), por_semana AS (
            SELECT semana, count(*) AS n FROM coincidencias WHERE semana IS NOT NULL GROUP BY semana
        ), por_medio AS (
            SELECT COALESCE(medio, %(medio_sin_nombre)s) AS medio, plataforma, count(*) AS n
            FROM coincidencias
            GROUP BY COALESCE(medio, source_media), medio, plataforma
        ), por_clasificacion AS (
            SELECT clasificacion_principal, count(*) AS n
            FROM coincidencias WHERE clasificacion_principal IS NOT NULL GROUP BY clasificacion_principal
        ), por_categoria AS (
            SELECT categoria_odio_pred, count(*) AS n FROM coincidencias
            WHERE clasificacion_principal = 'ODIO' AND categoria_odio_pred IS NOT NULL
            GROUP BY categoria_odio_pred
        )
        SELECT count(*) AS total,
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
               COALESCE((SELECT jsonb_object_agg(plataforma, n) FROM por_plataforma), '{{}}') AS plataformas,
               COALESCE((SELECT jsonb_agg(p ORDER BY semana) FROM por_semana p), '[]') AS semanas,
               COALESCE((SELECT jsonb_agg(p ORDER BY n DESC, medio, plataforma) FROM por_medio p), '[]') AS por_medio,
               COALESCE((SELECT jsonb_object_agg(clasificacion_principal, n) FROM por_clasificacion), '{{}}') AS clasificaciones,
               COALESCE((SELECT jsonb_object_agg(categoria_odio_pred, n) FROM por_categoria), '{{}}') AS categorias
        FROM coincidencias
    """
    with _pooled_conn() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        return dict(zip((col.name for col in cur.description), cur.fetchone()))


@st.cache_data(ttl=3600, max_entries=50, show_spinner=False)
def _load_buscador_muestra(
    termino: str, plataforma: str | None, categoria: str | None,
    fecha_desde: date | None, fecha_hasta: date | None, limite: int = 5000,
) -> pd.DataFrame:
    """Recupera los mensajes más recientes con los mismos filtros que los agregados."""
    where, categoria_sql, params = _filtros_sql(termino, plataforma, categoria, fecha_desde, fecha_hasta)
    params.update(fuentes=list(_catalogo_buscador()), limite=limite)
    # Sin categoría se puede limitar antes de consultar la clasificación de cada mensaje.
    limite_sql = "LIMIT %(limite)s"
    preseleccion = f"{_ORDEN_RECIENTES} {limite_sql}" if not categoria else ""
    with _pooled_conn() as conn:
        return pd.read_sql_query(
            f"""
            SELECT m.message_uuid, m.content_original, m.source_media, m.platform, m.created_at,
                   e.clasificacion_principal, e.categoria_odio_pred, e.intensidad_pred, e.resumen_motivo
            FROM (
                SELECT m.message_uuid, m.content_original, m.source_media, m.platform, m.created_at
                FROM processed.mensajes m
                WHERE {where}
                {preseleccion}
            ) m
            {_CLASIFICACION}
            {categoria_sql}
            {_ORDEN_RECIENTES}
            {limite_sql}
            """,
            conn, params=params,
        )
