"""Sección «Términos frecuentes» del dashboard."""
from __future__ import annotations

import html
import json
import re
import sys
import unicodedata
from collections import Counter, deque
from collections.abc import Iterable
from pathlib import Path
from typing import Any, List, Optional, Tuple

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from components.anonimizacion import MENCION_MASCARA
from components.chart_style import (
    INK, MUTED, NAVY, SUBTLE, encabezado_grafico, fmt_int, fmt_pct, kpi_tarjetas, nota_fuente,
)
from components.constants import CATEGORIAS_LABELS, _expand_platforms, platform_label
from components.db_helpers import _pooled_conn, _public_medio_label, load_filter_options
from components.exports import render_descargas_menu
from components.terminos_familias import FAMILIAS, agrupar_variantes, etiqueta, familia_de, ocultar_menciones
from components.ui import _render_section_header, _role_can_access_raw

try:
    from terminos_exclusion_oficial import TERMINOS_EXCLUSION_LEMAS
except ImportError:
    import importlib.util as _ilu
    TERMINOS_EXCLUSION_LEMAS = frozenset()
    for _p in (_HERE / "terminos_exclusion_oficial.py", _HERE.parent / "terminos_exclusion_oficial.py"):
        if _p.exists():
            _spec = _ilu.spec_from_file_location("terminos_exclusion_oficial", _p)
            _mod = _ilu.module_from_spec(_spec)
            _spec.loader.exec_module(_mod)
            TERMINOS_EXCLUSION_LEMAS = _mod.TERMINOS_EXCLUSION_LEMAS
            break


def filtros_terminos(
    *,
    plataformas: Iterable[str] = (),
    medios: Iterable[str] = (),
    categorias: Iterable[str] = (),
    solo_candidatos: bool = True,
    ultimas_horas: int | None = None,
) -> dict:
    """Construye los argumentos de caché de la sección y del precalentado."""
    return dict(
        platforms=tuple(plataformas) or None,
        medios=tuple(medios) or None,
        categorias=tuple(categorias) or None,
        solo_candidatos=solo_candidatos,
        ultimas_horas=ultimas_horas,
    )


@st.cache_data(ttl=86400, max_entries=64)
def load_terminos(
    platforms: Optional[Tuple] = None,
    medios: Optional[Tuple] = None,
    categorias: Optional[Tuple] = None,
    solo_candidatos: bool = True,
    ultimas_horas: Optional[int] = None,
) -> pd.DataFrame:
    """Devuelve las combinaciones de matched_terms y su frecuencia en la columna n."""
    platforms = _expand_platforms(list(platforms) if platforms else None)
    medios = list(medios) if medios else None
    categorias = list(categorias) if categorias else None

    conds = ["pm.matched_terms IS NOT NULL", "pm.matched_terms != ''"]
    params = []
    need_llm_join = False

    if solo_candidatos:
        # «Candidatos» en UI: incluir is_candidate (p. ej. YouTube) aunque el ETL deje
        # has_hate_terms_match en FALSE, o filas solo marcadas por lexicón.
        conds.append("(pm.is_candidate = TRUE OR pm.has_hate_terms_match = TRUE)")
    if platforms:
        conds.append("pm.platform IN %s"); params.append(tuple(platforms))
    if medios:
        conds.append("pm.source_media IN %s"); params.append(tuple(medios))
    if categorias:
        conds.append("e.categoria_odio_pred IN %s"); params.append(tuple(categorias))
        need_llm_join = True
    if ultimas_horas:
        # Ingreso al sistema (p. ej. YT cargado hoy con comentario publicado hace días)
        conds.append(
            "COALESCE(pm.processed_at, pm.created_at) >= NOW() - (%s::integer * interval '1 hour')"
        )
        params.append(ultimas_horas)

    where = " AND ".join(conds)
    join_clause = "INNER JOIN processed.etiquetas_llm e USING (message_uuid)" if need_llm_join else ""

    with _pooled_conn() as conn:
        df = pd.read_sql(
            f"""
            SELECT pm.matched_terms, COUNT(*) AS n
            FROM processed.mensajes pm {join_clause}
            WHERE {where}
            GROUP BY pm.matched_terms
            """,
            conn, params=params,
        )
    return df


def _normalize_term_for_filter(token: str) -> str:
    """
    Normaliza términos para conteo/exclusión:
    minúsculas, sin tildes, sin artefactos de formato y espacios colapsados.
    """
    s = str(token or "").strip().lower()
    if not s:
        return ""
    s = "".join(
        c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn"
    )
    s = s.strip().strip("\"'`[](){}")
    # Conserva la marca de mención antes de eliminar la puntuación.
    if re.match(r"^[^\w@]*@", s):
        return MENCION_MASCARA
    s = re.sub(r"^[^\w]+|[^\w]+$", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    if not s:
        return ""
    if not re.search(r"[a-zñ]", s):
        return ""
    if len(s) <= 1:
        return ""
    return ocultar_menciones(s)


def _parse_and_normalize_matched_terms(value: Any) -> List[str]:
    """
    Convierte `matched_terms` (string/lista/JSON serializado) en tokens limpios.
    Mejora la exclusión evitando que entren términos con comillas/corchetes/ruido.
    """
    if value is None:
        return []
    if isinstance(value, float) and pd.isna(value):
        return []

    raw_tokens: List[Any] = []

    if isinstance(value, (list, tuple, set)):
        raw_tokens.extend(list(value))
    else:
        raw = str(value).strip()
        if not raw:
            return []

        parsed = None
        if raw.startswith("[") and raw.endswith("]"):
            try:
                parsed = json.loads(raw)
            except Exception:
                parsed = None

        if isinstance(parsed, list):
            raw_tokens.extend(parsed)
        elif isinstance(parsed, str):
            raw_tokens.append(parsed)
        else:
            # Soporta delimitadores mixtos frecuentes en matched_terms.
            raw_tokens.extend([t for t in re.split(r"[|,;]", raw) if t is not None])

    normalized: List[str] = []
    for tok in raw_tokens:
        nt = _normalize_term_for_filter(tok)
        if nt:
            normalized.append(nt)
    return normalized


_TERMINOS_EXCLUSION_NORM: frozenset = frozenset(
    x for x in (_normalize_term_for_filter(t) for t in TERMINOS_EXCLUSION_LEMAS) if x
)


def load_terminos_exclusion_set() -> frozenset:
    """Lemas excluidos normalizados. Fuente única: `terminos_exclusion_oficial.py` (generado desde el JSON)."""
    return _TERMINOS_EXCLUSION_NORM


def _filter_counter_terminos_neutros(counter: Counter, exclude: frozenset) -> Counter:
    """Quita del contador las claves cuya forma normalizada está en `exclude`."""
    out = Counter()
    for term, n in counter.items():
        nt = _normalize_term_for_filter(term)
        if not nt or nt in exclude:
            continue
        out[term] = n
    return out


def _contar_terminos(df: pd.DataFrame) -> Counter[str]:
    counter: Counter[str] = Counter()
    for terms_raw, n in df.itertuples(index=False, name=None):
        # Cada aparición cuenta, también cuando se repite dentro de la combinación.
        for term in _parse_and_normalize_matched_terms(terms_raw):
            counter[term] += n
    return counter


@st.cache_data(ttl=86400, max_entries=64)
def compute_terminos_counter(
    platforms: Optional[Tuple] = None,
    medios: Optional[Tuple] = None,
    categorias: Optional[Tuple] = None,
    solo_candidatos: bool = True,
    ultimas_horas: Optional[int] = None,
    filtro_neutros: bool = True,
) -> tuple[Counter[str], int, int, dict[str, list[str]]]:
    """Cuenta y agrupa los términos una vez por combinación de filtros."""
    df = load_terminos(
        platforms=platforms,
        medios=medios,
        categorias=categorias,
        solo_candidatos=solo_candidatos,
        ultimas_horas=ultimas_horas,
    )

    counter = _contar_terminos(df)
    n_tokens_antes = len(counter)

    exclude = load_terminos_exclusion_set() if filtro_neutros else frozenset()
    if filtro_neutros:
        counter = _filter_counter_terminos_neutros(counter, exclude)

    counter, variantes = agrupar_variantes(counter)
    return counter, n_tokens_antes, len(exclude), variantes


_TITULO = "Términos de odio más frecuentes"
_PERIODO_OPTIONS = {"Todo": None, "24 h": 24, "48 h": 48, "72 h": 72}
_VISTAS = ("Mapa por familias", "Nube", "Ranking")
_TOP_OPTIONS = (10, 25, 50)
_TOP_FAMILIAS = 30


def _unir(elementos: list[str]) -> str:
    if len(elementos) < 2:
        return "".join(elementos)
    return ", ".join(elementos[:-1]) + " y " + elementos[-1]


def _entre_comillas(termino: str) -> str:
    return f"«{etiqueta(termino)}»"


def _selector(label, options, *, default, **kwargs):
    if hasattr(st, "segmented_control"):
        return st.segmented_control(label, options, default=default, **kwargs) or default
    return st.radio(label, options, index=options.index(default), horizontal=True, **kwargs)


def _alcance(plataformas, medios, categorias, periodo, solo_candidatos, filtro_neutros) -> str:
    if plataformas or medios:
        origen = [
            _unir([ocultar_menciones(platform_label(p)) for p in plataformas]) or "todas las plataformas",
            _unir(medios) or "todos los medios",
        ]
    else:
        origen = ["todas las plataformas y medios"]
    partes = [*origen, "todo el período" if periodo == "Todo" else f"las últimas {periodo}"]
    if categorias:
        partes.append(_unir([CATEGORIAS_LABELS[c] for c in categorias]))
    if not solo_candidatos:
        partes.append("incluidos los mensajes sin marca de candidato")
    if not filtro_neutros:
        partes.append("incluidos los términos neutros o genéricos")
    return "Mostrando " + ", ".join(partes) + "."


def _cuentas_familias(top: list[tuple[str, int]]) -> Counter[str]:
    cuentas = Counter()
    for termino, menciones in top:
        cuentas[familia_de(termino)] += menciones
    return cuentas


def _render_leyenda(cuentas: Counter[str], total: int) -> None:
    items = []
    for familia, (nombre, color) in FAMILIAS.items():
        cuota = fmt_pct(100 * cuentas[familia] / total)
        items.append(
            f'<span style="display:inline-flex;align-items:center;gap:6px">'
            f'<span aria-hidden="true" style="width:10px;height:10px;background:{color}"></span>'
            f'{html.escape(nombre)} · {cuota}</span>'
        )
    st.markdown(
        f'<div style="display:flex;flex-wrap:wrap;gap:6px 16px;color:{MUTED};font-size:13px">'
        + "".join(items) + "</div>",
        unsafe_allow_html=True,
    )


def _fig_mapa(top: list[tuple[str, int]], cuentas: Counter[str]) -> go.Figure:
    familias = [familia for familia in FAMILIAS if cuentas[familia]]
    ids_familias = [f"familia:{familia}" for familia in familias]
    fig = go.Figure(go.Treemap(
        ids=ids_familias + [f"termino:{termino}" for termino, _ in top],
        parents=[""] * len(familias) + [f"familia:{familia_de(termino)}" for termino, _ in top],
        labels=[FAMILIAS[familia][0] for familia in familias]
        + [html.escape(etiqueta(termino)) for termino, _ in top],
        values=[cuentas[familia] for familia in familias] + [n for _, n in top],
        marker_colors=[FAMILIAS[familia][1] for familia in familias]
        + [FAMILIAS[familia_de(termino)][1] for termino, _ in top],
        branchvalues="total",
        tiling=dict(packing="squarify", pad=3),
        texttemplate="<b>%{label}</b><br>%{value:,.0f}",
        textfont=dict(color="white"),
        pathbar_visible=False,
        hovertemplate="%{label} · %{value:,.0f} menciones · %{percentRoot:.1%} del total<extra></extra>",
    ))
    fig.update_layout(height=520, margin=dict(l=0, r=0, t=5, b=5), separators=",.")
    return fig


def _html_nube(top: list[tuple[str, int]]) -> str:
    menciones_max = top[0][1]
    palabras = deque()
    for i, (termino, menciones) in enumerate(top):
        nombre = html.escape(etiqueta(termino))
        cifra = fmt_int(menciones)
        color = FAMILIAS[familia_de(termino)][1]
        tamano = max(13, menciones / menciones_max * 76)
        palabra = (
            f'<span title="{nombre} · {cifra} menciones" style="white-space:nowrap">'
            f'<span style="font-weight:700;font-size:{tamano:g}px;color:{color}">{nombre}</span>'
            f'<sup style="font-size:11px;color:{SUBTLE};margin-left:3px">{cifra}</sup></span>'
        )
        if i % 2:
            palabras.appendleft(palabra)
        else:
            palabras.append(palabra)
    return (
        '<div style="display:flex;flex-wrap:wrap;align-items:baseline;justify-content:center;gap:2px 16px">'
        + "".join(palabras) + "</div>"
    )


def _fig_ranking(top: list[tuple[str, int]]) -> go.Figure:
    nombres = [html.escape(etiqueta(termino)) for termino, _ in top]
    menciones = [n for _, n in top]
    fig = go.Figure(go.Bar(
        x=menciones,
        y=nombres,
        orientation="h",
        marker_color=[FAMILIAS[familia_de(termino)][1] for termino, _ in top],
        text=[fmt_int(n) for n in menciones],
        textposition="outside",
        textfont=dict(color=INK),
        cliponaxis=False,
        hovertemplate="%{y} · %{text} menciones<extra></extra>",
    ))
    fig.update_layout(
        height=max(360, len(top) * 24),
        margin=dict(l=8, r=18, t=8, b=10),
        separators=",.",
        showlegend=False,
        xaxis=dict(range=[0, max(menciones) * 1.22], showticklabels=False),
        yaxis=dict(type="category", categoryorder="array", categoryarray=nombres, autorange="reversed", automargin=True),
    )
    return fig


def _titulo_mapa(familia: str, cuota: float) -> str:
    if 30 <= cuota <= 36:
        proporcion = "un tercio"
    elif 23 <= cuota <= 27:
        proporcion = "una cuarta parte"
    elif 47 <= cuota <= 53:
        proporcion = "la mitad"
    else:
        proporcion = fmt_pct(cuota)

    titulares = {
        "deshumanizacion": "La deshumanización es el lenguaje de odio más frecuente",
        "insultos": "Los insultos y las vulgaridades son el lenguaje de odio más frecuente",
        "politicas": "Las etiquetas políticas son el lenguaje de odio más frecuente",
        "criminalizacion": "La criminalización y la violencia son el lenguaje de odio más frecuente",
        "otros": "«Otros» es la familia con más menciones",
    }
    titular = titulares.get(familia, f"«{FAMILIAS[familia][0]}» es la familia con más menciones")
    return f"{titular}: {proporcion} de las menciones"


def _detalle_terminos(top, total, variantes) -> pd.DataFrame:
    return pd.DataFrame([
        {
            "#": fmt_int(i),
            "Término": etiqueta(termino),
            "Menciones": fmt_int(n),
            "Familia": FAMILIAS[familia_de(termino)][0],
            "% del total": fmt_pct(100 * n / total),
            "Variantes incluidas": ", ".join(etiqueta(variante) for variante in variantes.get(termino, [])),
        }
        for i, (termino, n) in enumerate(top, start=1)
    ])


def _nota_variantes(variantes: dict[str, list[str]]) -> str:
    nota = (
        "Las familias agrupan los términos por el tipo de lenguaje. "
        "Los términos sin familia asignada van a «Otros»."
    )
    if variantes:
        grupos = _unir([
            f"{_entre_comillas(canonico)} incluye {_unir([_entre_comillas(v) for v in incluidas])}"
            for canonico, incluidas in variantes.items()
        ])
        return f"Las variantes de un mismo término se agrupan: {grupos}. {nota}"
    return nota


@st.fragment
def _render_vistas(top, mapa, ranking, cuentas, dominante, cuota, variantes, solo_candidatos) -> None:
    lider, menciones_lider = top[0]
    with st.container(border=True, key="term_resultados"):
        st.html(
            "<style>.st-key-term_resultados{margin-top:12px}"
            ".st-key-term_vista button,.st-key-term_topn button{padding-inline:5px}</style>"
        )
        cabecera, controles = st.columns([3, 2])
        with controles:
            col_vista = col_top = controles
            if st.session_state.get("term_vista") == "Ranking":
                col_vista, col_top = st.columns([3, 2])
            with col_vista:
                vista = _selector(
                    "Vista", _VISTAS, default=_VISTAS[0], key="term_vista",
                    label_visibility="collapsed",
                )
            if vista == "Ranking":
                with col_top:
                    top_n = _selector(
                        "Cantidad de términos", _TOP_OPTIONS, default=25,
                        format_func=lambda n: f"Top {n}", key="term_topn", label_visibility="collapsed",
                    )

        with cabecera:
            if vista == "Mapa por familias":
                encabezado_grafico(
                    _titulo_mapa(dominante, cuota),
                    "Cada rectángulo es un término; su tamaño, las veces que aparece. El color indica la familia de lenguaje.",
                )
            elif vista == "Nube":
                nombres = [_entre_comillas(termino) for termino, _ in top[:3]]
                titulo = f"{_unir(nombres)}, los términos que más se repiten"
                if len(nombres) == 1:
                    titulo = f"{nombres[0]}, el único término de la nube"
                encabezado_grafico(
                    titulo,
                    "Tamaño de la palabra según sus menciones; el número indica cuántas. Color según la familia de lenguaje.",
                )
            else:
                mensajes = "candidatos" if solo_candidatos else "seleccionados"
                encabezado_grafico(
                    f"{_entre_comillas(lider)} encabeza el ranking con {fmt_int(menciones_lider)} menciones",
                    f"Menciones de cada término en los mensajes {mensajes}. Color según la familia de lenguaje.",
                )

        _render_leyenda(cuentas, sum(cuentas.values()))
        if vista == "Mapa por familias":
            st.plotly_chart(mapa, use_container_width=True, theme=None, key="term_mapa")
        elif vista == "Nube":
            st.markdown(_html_nube(top[:_TOP_FAMILIAS]), unsafe_allow_html=True)
        else:
            fig = ranking if top_n == _TOP_OPTIONS[-1] else _fig_ranking(top[:top_n])
            st.plotly_chart(fig, use_container_width=True, theme=None, key="term_ranking")
        nota_fuente(_nota_variantes(variantes), font_size=12.5)


def render_terminos():
    cabecera, descargas = st.columns([6, 1])
    with cabecera:
        _render_section_header(
            _TITULO,
            "Palabras del diccionario de odio que aparecen en los mensajes candidatos, de la más a la menos frecuente.",
        )

    opts = load_filter_options(_role_can_access_raw())
    medios_por_nombre = {}
    for medio in opts["medios"]:
        nombre = ocultar_menciones(_public_medio_label(medio) or MENCION_MASCARA)
        medios_por_nombre.setdefault(nombre, []).append(medio)

    fc1, fc2, fc3, fc4, fc5 = st.columns([1, 1, 1, 1.4, 0.7], vertical_alignment="bottom")
    sel_platforms = fc1.multiselect(
        "Plataforma", opts["platforms"], default=[], key="term_plat",
        format_func=lambda p: ocultar_menciones(platform_label(p)),
        placeholder="Todas las plataformas",
    )
    sel_medios = fc2.multiselect(
        "Medio", sorted(medios_por_nombre), default=[], key="term_med",
        placeholder="Todos los medios",
    )
    sel_cats = fc3.multiselect(
        "Categoría de odio",
        options=list(CATEGORIAS_LABELS),
        format_func=CATEGORIAS_LABELS.get,
        default=[], key="term_cat",
        placeholder="Todas las categorías",
    )
    with fc4:
        periodo = _selector(
            "Período", tuple(_PERIODO_OPTIONS), default="Todo", key="term_periodo",
            help="Se cuenta por fecha de ingreso al sistema, para que los comentarios de YouTube recién cargados aparezcan en 24/48/72 h.",
        )
    with fc5.popover("Opciones"):
        solo_candidatos = st.checkbox(
            "Solo candidatos a odio",
            value=True, key="term_cand",
            help="Mensajes marcados como candidatos o con coincidencia en el diccionario.",
        )
        n_exclusion = len(load_terminos_exclusion_set())
        filtro_neutros = st.checkbox(
            "Ocultar términos neutros o genéricos",
            value=True, key="term_filtro_neutros",
            help=f"Excluye los {fmt_int(n_exclusion)} lemas de la lista oficial.",
        )

    alcance = _alcance(sel_platforms, sel_medios, sel_cats, periodo, solo_candidatos, filtro_neutros)
    st.markdown(f'<p style="font-size:13px;color:{MUTED}">{html.escape(alcance)}</p>', unsafe_allow_html=True)

    filtros = filtros_terminos(
        plataformas=sel_platforms,
        medios=(medio for nombre in sel_medios for medio in medios_por_nombre[nombre]),
        categorias=sel_cats,
        solo_candidatos=solo_candidatos,
        ultimas_horas=_PERIODO_OPTIONS[periodo],
    )
    if load_terminos(**filtros).empty:
        st.warning("No hay términos detectados con los filtros seleccionados.")
        return

    counter, n_tokens_antes, n_exclusion, variantes = compute_terminos_counter(
        **filtros, filtro_neutros=filtro_neutros,
    )
    if filtro_neutros and not n_exclusion:
        st.warning("La lista oficial de exclusión está vacía. Revisa el despliegue de la lista.")
    if not counter:
        st.warning(
            "No quedan términos tras aplicar el filtro. "
            "Desactiva «Ocultar términos neutros o genéricos» o amplía la plataforma, el medio o el período."
        )
        return

    top = sorted(counter.items(), key=lambda par: (-par[1], par[0]))[:100]
    top_familias = top[:_TOP_FAMILIAS]
    cuentas = _cuentas_familias(top_familias)
    dominante = cuentas.most_common(1)[0][0]
    cuota = 100 * cuentas[dominante] / sum(cuentas.values())
    lider, menciones_lider = top[0]
    detalle_lider = f"{fmt_int(menciones_lider)} menciones"
    if lider in variantes:
        detalle_lider += f" (con {_unir([_entre_comillas(v) for v in variantes[lider]])})"
    detalle_distintos = (
        f"tras excluir los neutros ({fmt_int(n_tokens_antes)} antes)"
        if filtro_neutros else "incluye términos neutros o genéricos"
    )
    kpi_tarjetas([
        ("Términos distintos", fmt_int(len(counter)), detalle_distintos),
        ("Término más frecuente", _entre_comillas(lider), detalle_lider),
        ("Familia más presente", FAMILIAS[dominante][0], f"{fmt_pct(cuota)} de las menciones de los 30 primeros"),
    ], value_colors=[NAVY, INK, FAMILIAS[dominante][1]], color_detalle=MUTED)

    mapa = _fig_mapa(top_familias, cuentas)
    ranking = _fig_ranking(top[:_TOP_OPTIONS[-1]])
    _render_vistas(top, mapa, ranking, cuentas, dominante, cuota, variantes, solo_candidatos)

    detalle = _detalle_terminos(top, sum(counter.values()), variantes)
    with st.expander("Ver la tabla de los 100 términos más frecuentes"):
        st.dataframe(detalle, use_container_width=True, hide_index=True)

    with descargas:
        render_descargas_menu(
            "terminos_frecuentes",
            _TITULO,
            csv_items=[
                ("ranking", detalle.head(_TOP_OPTIONS[-1]).drop(columns=["#", "% del total"])),
                ("detalle_de_los_100_primeros", detalle),
            ],
            fig_items=[
                {"title": "Mapa por familias", "fig": mapa, "kind": "plotly"},
                {"title": "Ranking", "fig": ranking, "kind": "plotly"},
            ],
            bajo_demanda=True,
        )
