"""Semáforo diario del dashboard ReTo y desglose agregado de alertas en X."""
from __future__ import annotations

import html
import re
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import List, Optional

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from components.constants import CATEGORIAS_LABELS, PLATFORM_DISPLAY
from components.chart_style import MUTED, NAVY, encabezado_grafico, fmt_int, fmt_pct, kpi_tarjetas, nota_fuente
from components.exports import render_descargas_menu
from components.ui import _render_section_header
from components.db_helpers import _pooled_conn
from semaforo_diario import MULTIPLICADOR_UMBRAL

VENTANA_DIAS_DASHBOARD = 60   # histórico que trae la query (más que los 30 que se muestran)
DIAS_FRANJA = 30              # ventana de la franja de días
_ORDEN_PLATAFORMAS = ("x", "youtube")
_ROJO_ALERTA = "#A32D2D"
_ESTADOS_DIA = {
    True: ("alert", "Alerta"),
    False: ("ok", "Normal"),
    None: ("unknown", "Sin datos suficientes"),
}


@st.cache_data(ttl=86400, max_entries=64)
def load_semaforo_diario(dias: int = VENTANA_DIAS_DASHBOARD) -> pd.DataFrame:
    """Últimos `dias` de processed.semaforo_diario, ambas plataformas."""
    query = """
        SELECT platform, fecha, semaforo_rojo, volumen_total, volumen_alta,
               senal_valor, senal_suavizada_3d, media_referencia_21d
        FROM processed.semaforo_diario
        WHERE fecha >= CURRENT_DATE - (%s::text || ' days')::interval
        ORDER BY platform, fecha
    """
    with _pooled_conn() as conn:
        df = pd.read_sql(query, conn, params=(dias,))
    if not df.empty:
        df["fecha"] = pd.to_datetime(df["fecha"])
    return df


def _plataformas_presentes(df: pd.DataFrame) -> List[str]:
    if df.empty:
        return []
    presentes = set(df["platform"].unique())
    return [p for p in _ORDEN_PLATAFORMAS if p in presentes]


# ------------------------------------------------------------------ #
# Semáforo (3 luces) — estado actual por plataforma
# ------------------------------------------------------------------ #

def _norm_semaforo(rojo) -> Optional[bool]:
    """Normaliza `semaforo_rojo` a True/False/None nativos de Python.

    numpy.bool_(False) is False da False en Python: nunca comparar por
    identidad valores que vienen de pandas. Siempre pd.isna() + bool().
    """
    if pd.isna(rojo):
        return None
    return bool(rojo)


def _semaphore_html(rojo) -> str:
    rojo = _norm_semaforo(rojo)
    if rojo is True:
        cls = ("reto-light red lit", "reto-light amber", "reto-light green")
    elif rojo is False:
        cls = ("reto-light red", "reto-light amber", "reto-light green lit")
    else:
        cls = ("reto-light red", "reto-light amber lit", "reto-light green")
    lights = "".join(f'<div class="{c}"></div>' for c in cls)
    return f'<div class="reto-semaphore" aria-hidden="true">{lights}</div>'


def _status_text(rojo) -> tuple[str, str]:
    rojo = _norm_semaforo(rojo)
    if rojo is True:
        return "Actividad fuera de lo común", "alert"
    if rojo is False:
        return "Todo normal", "ok"
    return "Todavía no hay datos suficientes", "unknown"


def _nombre_plataforma_html(plat: str) -> str:
    nombre = html.escape(PLATFORM_DISPLAY[plat])
    if plat == "youtube":
        nombre += ' <span class="reto-preliminar">Preliminar</span>'
    return nombre


def _plat_card_html(plat: str, rojo: Optional[bool], fecha, volumen) -> str:
    status_text, status_cls = _status_text(rojo)
    semaphore = _semaphore_html(rojo)
    fecha_s = fecha.strftime("%d/%m/%Y") if pd.notna(fecha) else "—"
    vol_s = f"{fmt_int(volumen)} mensajes" if pd.notna(volumen) else "sin volumen registrado"
    return (
        '<div class="reto-plat-card">'
        f"{semaphore}"
        "<div>"
        f'<p class="reto-plat-name">{_nombre_plataforma_html(plat)}</p>'
        f'<p class="reto-plat-status {status_cls}">{html.escape(status_text)}</p>'
        f'<p class="reto-plat-caption">Último día con datos: {fecha_s} · {vol_s}</p>'
        "</div>"
        "</div>"
    )


# ------------------------------------------------------------------ #
# Franja de los últimos 30 días
# ------------------------------------------------------------------ #

def _fecha_corta(d: date) -> str:
    return f"{d.day:02d}/{d.month:02d}"


def _ultimos_dias(df_p: pd.DataFrame) -> pd.DataFrame:
    if df_p.empty:
        return df_p
    fechas = pd.date_range(end=df_p["fecha"].max(), periods=DIAS_FRANJA, freq="D", name="fecha")
    return df_p.set_index("fecha").reindex(fechas).reset_index()


def _day_strip_html(dias: pd.DataFrame) -> str:
    cells = []
    for i, (d, rojo) in enumerate(zip(dias["fecha"], dias["semaforo_rojo"])):
        cls, label = _ESTADOS_DIA[_norm_semaforo(rojo)]
        ultimo = i == len(dias) - 1
        marcar = " latest" if ultimo else ""
        fecha_eje = (
            f'<span class="reto-day-date">{_fecha_corta(d)}</span>' if i % 5 == 0 or ultimo else ""
        )
        cells.append(
            '<div class="reto-day-col">'
            f'<div class="reto-day {cls}{marcar}" title="{d:%d/%m/%Y} · {label}"></div>'
            f'{fecha_eje}</div>'
        )
    return '<div class="reto-day-strip">' + "".join(cells) + "</div>"


_LEGEND_HTML = (
    '<div class="reto-strip-legend">'
    '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot ok"></span>Normal</span>'
    '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot alert"></span>Alerta</span>'
    '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot unknown"></span>Sin datos suficientes</span>'
    '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot latest"></span>Último día</span>'
    '</div>'
)


def _n_dias(n: int) -> str:
    return f"{n} día" if n == 1 else f"{n} días"


def _titulo_mes(alertas: dict[str, int]) -> str:
    if list(alertas) == ["x", "youtube"]:
        n_x, n_yt = alertas["x"], alertas["youtube"]
        if n_x and n_yt:
            return f"En el último mes, X estuvo en alerta {_n_dias(n_x)} y YouTube {n_yt}"
        if not (n_x or n_yt):
            return "X y YouTube no tuvieron alertas en el último mes"
    frases = []
    for plat, n in alertas.items():
        nombre = PLATFORM_DISPLAY[plat]
        frases.append(f"{nombre} estuvo en alerta {_n_dias(n)}" if n else f"{nombre} no tuvo alertas")
    return " y ".join(frases) + " en el último mes"


def _render_ultimo_mes(franjas: dict[str, pd.DataFrame]) -> None:
    alertas = {plat: int(dias["semaforo_rojo"].eq(True).sum()) for plat, dias in franjas.items()}
    with st.container(border=True):
        encabezado_grafico(
            _titulo_mes(alertas),
            "Cada casilla es un día. Un día entra en alerta cuando la señal de los últimos 3 días "
            "supera en un 50 % o más la media de las 3 semanas anteriores.",
        )
        for plat, dias in franjas.items():
            st.markdown(
                f'<div class="reto-strip-label"><span>{_nombre_plataforma_html(plat)}</span>'
                f'<span class="reto-strip-label-n">{_n_dias(alertas[plat])} en alerta</span></div>'
                + _day_strip_html(dias),
                unsafe_allow_html=True,
            )
        st.markdown(_LEGEND_HTML, unsafe_allow_html=True)


def _porcentaje(valor, dec: int = 1) -> str:
    return fmt_pct(valor, dec=dec) if pd.notna(valor) else "—"


def _figura_senal_x(dias: pd.DataFrame) -> go.Figure:
    senal = dias["senal_suavizada_3d"]
    referencia = dias["media_referencia_21d"]
    umbral = MULTIPLICADOR_UMBRAL * referencia.where(referencia > 0)
    alertas = dias["semaforo_rojo"].eq(True).fillna(False)
    hover = [
        f"Señal {_porcentaje(s)} · umbral {_porcentaje(u)} · {fmt_int(v)} mensajes"
        + (" · En alerta" if alerta else "")
        for s, u, v, alerta in zip(senal, umbral, dias["volumen_total"], alertas)
    ]
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=dias["fecha"], y=senal, name="Señal de 3 días", mode="lines",
        line=dict(color=NAVY, width=2.2),
        customdata=hover, hovertemplate="%{customdata}<extra></extra>",
    ))
    fig.add_trace(go.Scatter(
        x=dias["fecha"], y=umbral, name="Umbral de alerta", mode="lines",
        line=dict(color=_ROJO_ALERTA, width=1.5, dash="dot"), hoverinfo="skip",
    ))
    fig.add_trace(go.Scatter(
        x=dias.loc[alertas, "fecha"], y=senal[alertas], mode="markers", showlegend=False,
        marker=dict(size=9, color=_ROJO_ALERTA, line=dict(color="#FFFFFF", width=1)),
        hoverinfo="skip",
    ))
    medio_dia = pd.Timedelta(hours=12)
    for fecha in dias.loc[alertas, "fecha"]:
        fig.add_shape(
            type="rect", xref="x", x0=fecha - medio_dia, x1=fecha + medio_dia,
            yref="paper", y0=0, y1=1, fillcolor=_ROJO_ALERTA, opacity=0.07,
            line_width=0, layer="below",
        )
    fig.update_layout(
        height=300, margin=dict(l=8, r=8, t=36, b=8), separators=",.",
        hovermode="x unified",
        legend=dict(orientation="h", y=1.02, yanchor="bottom"),
        xaxis=dict(type="date", tickformat="%d/%m", hoverformat="%d/%m/%Y", automargin=True),
        yaxis=dict(ticksuffix=" %", rangemode="tozero", automargin=True),
    )
    return fig


def _titulo_senal_x(dias: pd.DataFrame) -> str:
    ultima = dias.iloc[-1]
    fecha = _fecha_corta(ultima["fecha"])
    senal, ref = ultima["senal_suavizada_3d"], ultima["media_referencia_21d"]
    roja = _norm_semaforo(ultima["semaforo_rojo"])
    if roja is None or pd.isna(senal) or pd.isna(ref) or ref <= 0:
        return f"El {fecha} no hubo datos suficientes para evaluar la señal de X"
    comparacion = "por encima" if roja else "por debajo"
    titulo = (
        f"El {fecha} la señal de X fue {_porcentaje(senal)}, {comparacion} de su umbral "
        f"({_porcentaje(MULTIPLICADOR_UMBRAL * ref)})"
    )
    if roja:
        return titulo
    ultima_alerta = dias.loc[dias["semaforo_rojo"].eq(True), "fecha"].max()
    if pd.notna(ultima_alerta):
        return f"{titulo}; la última alerta fue el {_fecha_corta(ultima_alerta)}"
    return f"{titulo}; sin alertas en el último mes"


def _render_senal_x(dias: pd.DataFrame, fig: go.Figure) -> None:
    with st.container(border=True):
        encabezado_grafico(
            _titulo_senal_x(dias),
            "% de mensajes con señal de odio (media de 3 días) frente al umbral de alerta "
            "(1,5 × la media de las 3 semanas anteriores).",
        )
        st.plotly_chart(fig, theme=None, use_container_width=True, key="semaforo_senal_x")
        nota_fuente()


def _tabla_tecnica(df: pd.DataFrame) -> pd.DataFrame:
    def formatear_senal(valor, plat: str) -> str:
        if pd.isna(valor):
            return "—"
        if plat == "x":
            return fmt_pct(valor, dec=2)
        volumen = f"{valor:,.2f}".translate(str.maketrans(",.", ".,"))
        return f"{volumen} mensajes"

    filas = []
    for fila in df.sort_values(["platform", "fecha"], ascending=[True, False]).itertuples(index=False):
        ref = fila.media_referencia_21d
        umbral = MULTIPLICADOR_UMBRAL * ref if pd.notna(ref) and ref > 0 else None
        filas.append({
            "Plataforma": PLATFORM_DISPLAY[fila.platform],
            "Fecha": fila.fecha.strftime("%d/%m/%Y"),
            "Estado": _ESTADOS_DIA[_norm_semaforo(fila.semaforo_rojo)][1],
            "Mensajes": fmt_int(fila.volumen_total),
            "Señal 3 días": formatear_senal(fila.senal_suavizada_3d, fila.platform),
            "Referencia 21 días": formatear_senal(ref, fila.platform),
            "Umbral": formatear_senal(umbral, fila.platform),
        })
    return pd.DataFrame(filas)


# ------------------------------------------------------------------ #
# «¿Qué disparó la alerta?» — desglose de un día en rojo (solo X)
# ------------------------------------------------------------------ #
# El semáforo de X usa processed.scores.priority='alta' (modelo de
# prefiltro), NO el LLM. Por eso la parte del LLM puede ir 1-2 días atrasada.
# Solo se muestran agregados: nunca se muestra texto, autor ni cuenta.

DIAS_VENTANA_ALERTA = 3       # = VENTANA_SUAVIZADO_DIAS del semáforo
DIAS_REFERENCIA = 21          # = VENTANA_REFERENCIA_DIAS del semáforo
MIN_MENSAJES_TEMA = 5         # no listar temas con menos mensajes en la ventana
TOP_FILAS_DESGLOSE = 5
COBERTURA_LLM_MINIMA = 0.30   # por debajo, la parte LLM se muestra como provisional
CORTE_V22BCRIT = date(2026, 10, 19)  # criterio LLM nuevo en X desde esta fecha

_CATEGORIAS_CORTAS = {
    "odio_etnico_cultural_religioso": "étnico, cultural o religioso",
    "odio_genero_identidad_orientacion": "de género",
    "odio_condicion_social_economica_salud": "por condición social, económica o de salud",
    "odio_ideologico_politico": "ideológico",
    "odio_personal_generacional": "personal o generacional",
    "odio_profesiones_roles_publicos": "contra profesiones o cargos públicos",
}

# Copia de TOPIC_PATTERNS / TARGET_PATTERNS de analisis_contexto_semanal.py
# (ese módulo trae openai al importarse). Mantener sincronizado.
_TEMAS_SEMAFORO = {
    "Inmigración / fronteras": r"inmigra|\bmenas?\b|cayuco|patera|irregular|frontera|deporta|acogida",
    "Gobierno / Sánchez": r"sánchez|sanchez|gobierno|moncloa|presidente|consejo de ministros",
    "PP / Vox": r"\bvox\b|abascal|ayuso|\bpp\b|feijó|partido popular",
    "Islam / religión": r"islam|musulm|moro|mezquita|allah|ramadán|cristian|iglesia",
    "Cataluña / independentismo": r"cataluñ|independ|puigdemont|proces|separatis",
    "DANA / Valencia": r"\bdana\b|valencia|paiporta|inundaci|riada",
    "Violencia de género": r"violencia.*géner|machis|feminicid|víctima.*mujer",
    "Trump / EEUU / geopolítica": r"trump|estados unidos|eeuu|elon|musk|geopolít",
    "Israel / Gaza": r"israel|gaza|palestin|genocid|hamás",
    "LGTB / transexualidad": r"trans\b|lgtb|orgullo|drag|homosexual",
    "Economía / vivienda": r"inflaci|precio|sueldo|paro|desempleo|vivienda|hipoteca",
    "Educación": r"educaci|colegio|universidad|profesor|adoctrin",
    "Sanidad": r"sanidad|hospital|médico|salud|enferm",
    "Fútbol / deporte": (
        r"f[uú]tbol|\brfef\b|eurocopa|\bestadios?\b|\bgradas?\b|\bhinchas?\b|"
        r"[áa]rbitr|vin[ií]cius|lamine|yamal|\bla roja\b"
    ),
    "Racismo / insultos raciales": r"racis|\bsimios?\b|\bmacacos?\b|monkey",
}

_COLECTIVOS_SEMAFORO = {
    "Inmigrantes (genérico)": r"inmigran|migrante|migración|extranjero|irregular|sin papeles",
    "Árabes / musulmanes": r"moro|árabe|musulm|islam|marroquí|magreb|mezquita",
    "Latinos / sudamericanos": r"latino|sudaca|hispano|peruano|venezolano|colombiano|ecuatoriano|panchos",
    "Gitanos": r"gitano|romaní|caló",
    "Africanos / negros": r"negro|african|subsaharian|senegal|mali\b",
    "Mujeres / feministas": r"mujer|feminista|feminaz",
    "LGTB+": r"homosexual|gay|maricón|lgtb|trans\b|homofob|lesbiana",
    "Políticos (genérico)": r"polític|gobernante|gobierno|diputad|senador",
    "Sánchez / PSOE / izquierda": r"sánchez|sanchez|\bpsoe\b|izquierd|socialista|comunista|moncloa",
    "PP / Vox / derecha": r"\bvox\b|abascal|ayuso|\bpp\b|feijó|derech",
    "Periodistas / medios": r"periodista|prensa|medio de comunicación|televisión",
    "Jueces / policía": r"policía|guardia civil|juez|jueces|fiscal",
    "Discapacidad (como insulto)": r"subnormal|retrasad|discapac|minusválid|mongol",
    "Personas mayores": r"viejo|ancian|boomer",
}


def _rangos_alerta(fecha_alerta: date) -> tuple[date, date, date, date]:
    """(ini_ventana, fin_ventana, ini_ref, fin_ref). La referencia NO se
    solapa con la ventana: así la comparación es limpia."""
    fin_v = fecha_alerta
    ini_v = fin_v - timedelta(days=DIAS_VENTANA_ALERTA - 1)
    fin_r = ini_v - timedelta(days=1)
    ini_r = fin_r - timedelta(days=DIAS_REFERENCIA - 1)
    return ini_v, fin_v, ini_r, fin_r


@st.cache_data(ttl=86400, max_entries=64)
def load_desglose_alerta_x(fecha_alerta: date) -> pd.DataFrame:
    """Mensajes de X con priority='alta' en ventana de alerta + referencia.
    El texto se usa solo para contar temas en memoria; nunca se muestra."""
    ini_v, fin_v, ini_r, _ = _rangos_alerta(fecha_alerta)
    query = """
        SELECT m.created_at::date              AS fecha,
               LOWER(LEFT(m.content_original, 400)) AS texto,
               e.clasificacion_principal       AS llm_clasif,
               e.categoria_odio_pred           AS llm_categoria
        FROM processed.mensajes m
        JOIN processed.scores s USING (message_uuid)
        LEFT JOIN processed.etiquetas_llm e USING (message_uuid)
        WHERE m.platform IN ('x', 'twitter')
          AND s.priority = 'alta'
          AND m.created_at >= %s
          AND m.created_at <  %s
    """
    with _pooled_conn() as conn:
        df = pd.read_sql(query, conn, params=(ini_r, fin_v + timedelta(days=1)))
    if not df.empty:
        df["fecha"] = pd.to_datetime(df["fecha"]).dt.date
        df["periodo"] = df["fecha"].map(
            lambda d: "alerta" if ini_v <= d <= fin_v else "habitual"
        )
    return df


def _contar_patrones(textos: pd.Series, patrones: dict) -> pd.Series:
    """Nº de mensajes que mencionan cada patrón (un mensaje cuenta una vez)."""
    textos = textos.fillna("")
    return pd.Series(
        {k: int(textos.str.contains(p, regex=True).sum()) for k, p in patrones.items()},
        dtype="int64",
    )


def _tabla_crecimiento(
    n_alerta: pd.Series, total_alerta: int,
    n_habitual: pd.Series, total_habitual: int,
    min_n: int = MIN_MENSAJES_TEMA,
) -> pd.DataFrame:
    """% de mensajes por etiqueta en la alerta vs lo habitual, ordenado por
    lo que más creció (puntos porcentuales)."""
    t = pd.DataFrame({"n": n_alerta, "n_ref": n_habitual}).fillna(0)
    t["pct"] = 100.0 * t["n"] / max(total_alerta, 1)
    t["pct_ref"] = 100.0 * t["n_ref"] / max(total_habitual, 1)
    t["dif_pp"] = t["pct"] - t["pct_ref"]
    t = t[t["n"] >= min_n].sort_values("dif_pp", ascending=False)
    return t


def _diagnostico_volumen(df_x: pd.DataFrame, fecha_alerta: date) -> dict:
    """¿El % subió por más mensajes 'alta' o por menos volumen total?"""
    ini_v, fin_v, ini_r, fin_r = _rangos_alerta(fecha_alerta)
    d = df_x["fecha"].dt.date
    v = df_x[(d >= ini_v) & (d <= fin_v)]
    r = df_x[(d >= ini_r) & (d <= fin_r)]
    out = {
        "alta_v": v["volumen_alta"].mean(), "alta_r": r["volumen_alta"].mean(),
        "tot_v": v["volumen_total"].mean(), "tot_r": r["volumen_total"].mean(),
    }
    alta_v, alta_r, tot_v, tot_r = (out[k] for k in ("alta_v", "alta_r", "tot_v", "tot_r"))
    if pd.notna(alta_r) and alta_r > 0 and pd.notna(alta_v) and alta_v >= 1.2 * alta_r:
        out["tipo"] = "mas_odio"
        out["texto"] = (
            "La alerta responde a **más mensajes con señal de odio**, no a un día flojo de captura: "
            f"{fmt_int(round(alta_v))} al día frente a {fmt_int(round(alta_r))} habituales."
        )
    elif pd.notna(tot_r) and tot_r > 0 and pd.notna(tot_v) and tot_v <= 0.8 * tot_r:
        out["tipo"] = "menos_volumen"
        out["texto"] = (
            f"El porcentaje sube sobre todo porque **bajó el volumen total** de "
            f"mensajes ({fmt_int(round(tot_v))} al día frente a {fmt_int(round(tot_r))} habituales), no "
            f"porque haya más mensajes con señal de odio. Puede ser un día flojo "
            f"de captura: conviene revisarlo antes de leerlo como un pico real."
        )
    else:
        out["tipo"] = "proporcion"
        out["texto"] = (
            "Con un volumen parecido al habitual, **creció la proporción** de "
            "mensajes con señal de odio."
        )
    return out


def _puntos_porcentuales(valor: float) -> str:
    if abs(valor) < 0.05:
        return "0,0 pp"
    signo = "+" if valor > 0 else "−"
    return f"{signo}{abs(valor):.1f} pp".replace(".", ",")


def _titulo_desglose(fecha: date, diag: dict) -> str:
    inicio = f"Alerta del {_fecha_corta(fecha)}"
    if diag["tipo"] == "mas_odio":
        alta_v, alta_r = fmt_int(round(diag["alta_v"])), fmt_int(round(diag["alta_r"]))
        return f"{inicio}: {alta_v} mensajes con señal de odio al día, frente a {alta_r} habituales"
    if diag["tipo"] == "menos_volumen":
        return f"{inicio}: el porcentaje sube porque bajó el volumen de mensajes"
    return f"{inicio}: crece la proporción de mensajes con señal de odio"


def _render_kpis_desglose(fila: pd.Series, diag: dict, cobertura: float) -> None:
    senal, ref = fila["senal_suavizada_3d"], fila["media_referencia_21d"]
    alta_v, alta_r = diag["alta_v"], diag["alta_r"]
    det_senal, det_alta = "", ""
    if pd.notna(senal) and pd.notna(ref):
        det_senal = f"Habitual {fmt_pct(ref)} · {_puntos_porcentuales(senal - ref)}"
    if pd.notna(alta_v) and pd.notna(alta_r):
        cambio = round(alta_v - alta_r)
        signo = "+" if cambio > 0 else "−" if cambio < 0 else ""
        det_alta = f"Habitual {fmt_int(round(alta_r))} · {signo}{fmt_int(abs(cambio))}"
    kpi_tarjetas([
        ("Mensajes con señal de odio", _porcentaje(senal), det_senal),
        ("Con señal de odio, por día", fmt_int(round(alta_v)) if pd.notna(alta_v) else "—", det_alta),
        ("Ya clasificados en detalle", fmt_pct(cobertura * 100, dec=0), "de los mensajes de la ventana"),
    ], destacar_primero=False, color_detalle=MUTED)


def _render_diagnostico(texto: str) -> None:
    contenido = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", html.escape(texto))
    st.markdown(f'<div class="reto-diagnostico">{contenido}</div>', unsafe_allow_html=True)


def _titulo_crecimiento(tabla: pd.DataFrame, tipo: str) -> str:
    if tabla.empty:
        return f"Ningún {tipo} con suficientes mensajes en la ventana"
    nombre, dif = tabla.index[0], tabla.iloc[0]["dif_pp"]
    if dif >= 2:
        return f"{nombre}, el {tipo} que más crece"
    mayor = f"{max(dif, 0):.1f}".replace(".", ",")
    return f"Ningún {tipo} destaca: el mayor aumento es de {mayor} pp"


def _titulo_categorias(tabla: pd.DataFrame) -> str:
    if tabla.empty:
        return "Tipo de odio"
    cambio = tabla["dif_pp"]
    sube = _CATEGORIAS_CORTAS.get(cambio.idxmax(), "de otra categoría")
    baja = _CATEGORIAS_CORTAS.get(cambio.idxmin(), "de otra categoría")
    if cambio.max() >= 2 and cambio.min() <= -2:
        return f"Más odio {sube} y menos {baja} que lo habitual"
    if cambio.max() >= 2:
        return f"Más odio {sube} que lo habitual"
    if cambio.min() <= -2:
        return f"Menos odio {baja} que lo habitual"
    return "Reparto parecido al habitual"


def _render_panel_comparativo(tabla: pd.DataFrame, titulo: str, subtitulo: str) -> None:
    encabezado_grafico(titulo, subtitulo)
    if tabla.empty:
        return
    visibles = tabla.head(TOP_FILAS_DESGLOSE)
    maximo = visibles[["pct", "pct_ref"]].max().max() or 1
    filas = []
    for nombre, fila in visibles.iterrows():
        cambio = fila["dif_pp"]
        if abs(cambio) < 0.05:
            clase, flecha = "igual", ""
        elif cambio > 0:
            clase, flecha = "sube", "▲ "
        else:
            clase, flecha = "baja", "▼ "
        alerta, habitual = 100 * fila["pct"] / maximo, 100 * fila["pct_ref"] / maximo
        filas.append(
            '<div class="reto-comparacion">'
            f'<div class="reto-comparacion-cabecera"><b>{html.escape(str(nombre))}</b>'
            f'<span class="reto-comparacion-cambio {clase}">{flecha}{_puntos_porcentuales(cambio)}</span></div>'
            '<div class="reto-comparacion-barras" aria-hidden="true">'
            f'<div class="reto-barra-alerta" style="width:{alerta:.2f}%"></div>'
            f'<div class="reto-barra-habitual" style="width:{habitual:.2f}%"></div></div>'
            f'<div class="reto-comparacion-pie">{fmt_pct(fila["pct"])} frente a '
            f'{fmt_pct(fila["pct_ref"])} · {fmt_int(fila["n"])} mensajes</div></div>'
        )
    st.markdown("".join(filas), unsafe_allow_html=True)


def _render_notas_desglose(cobertura: float, inicio_ventana: date, inicio_referencia: date) -> None:
    st.markdown(
        '<div class="reto-strip-legend">'
        '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot reto-barra-alerta"></span>Días de la alerta</span>'
        '<span class="reto-strip-legend-item"><span class="reto-strip-legend-dot reto-barra-habitual"></span>Habitual (3 semanas anteriores)</span>'
        '</div>',
        unsafe_allow_html=True,
    )
    notas = [
        "Colectivos y temas se detectan por palabras clave, igual que en el análisis contextual semanal; "
        "un mensaje puede mencionar varios. Se muestran los que tienen al menos 5 mensajes en la ventana. "
        "Nunca se muestran textos ni cuentas.",
        "«Ya clasificados en detalle» indica la parte de los mensajes con señal de odio de la ventana "
        "que ha procesado el clasificador detallado. La cobertura aumenta con los días.",
    ]
    if cobertura < COBERTURA_LLM_MINIMA:
        notas.append(f"Solo está clasificado el {fmt_pct(cobertura * 100, dec=0)} de la ventana. Tómalo como provisional.")
    if inicio_ventana >= CORTE_V22BCRIT > inicio_referencia:
        notas.append(
            "Desde el 19/10 se aplica un criterio nuevo a X. Compara el reparto entre categorías; "
            "las cantidades de odio se calcularon con criterios distintos."
        )
    st.markdown(f'<p class="reto-desglose-nota">{html.escape(" ".join(notas))}</p>', unsafe_allow_html=True)


def _render_desglose_alerta_x(df_x: pd.DataFrame, dias: pd.DataFrame) -> None:
    fechas = dias.loc[dias["semaforo_rojo"].eq(True), "fecha"].dt.date.iloc[::-1].tolist()
    if not fechas:
        return

    with st.container(border=True):
        col_titulo, col_fecha = st.columns([3, 1])
        with col_fecha:
            fecha_sel = st.selectbox(
                "Día en alerta", fechas,
                format_func=lambda d: d.strftime("%d/%m/%Y"),
                key="semaforo_dia_alerta_x",
            )
        ini_v, fin_v, ini_r, fin_r = _rangos_alerta(fecha_sel)
        diag = _diagnostico_volumen(df_x, fecha_sel)
        with col_titulo:
            encabezado_grafico(
                _titulo_desglose(fecha_sel, diag),
                f"Se comparan los 3 días que mira el semáforo ({_fecha_corta(ini_v)}–{_fecha_corta(fin_v)}) "
                f"con las 3 semanas anteriores ({_fecha_corta(ini_r)}–{_fecha_corta(fin_r)}). Solo X.",
            )

        df_m = load_desglose_alerta_x(fecha_sel)
        alerta = df_m[df_m["periodo"] == "alerta"] if not df_m.empty else df_m
        habitual = df_m[df_m["periodo"] == "habitual"] if not df_m.empty else df_m
        n_alerta, n_habitual = len(alerta), len(habitual)
        n_clasif = int(alerta["llm_clasif"].notna().sum()) if n_alerta else 0
        cobertura = n_clasif / n_alerta if n_alerta else 0.0
        fila = dias.loc[dias["fecha"].dt.date == fecha_sel].iloc[0]
        _render_kpis_desglose(fila, diag, cobertura)

        if not n_alerta:
            _render_diagnostico(diag["texto"])
            st.info("Todavía no hay mensajes con señal de odio cargados para esa ventana.")
            return

        t_colec = _tabla_crecimiento(
            _contar_patrones(alerta["texto"], _COLECTIVOS_SEMAFORO), n_alerta,
            _contar_patrones(habitual["texto"], _COLECTIVOS_SEMAFORO), n_habitual,
        )
        t_temas = _tabla_crecimiento(
            _contar_patrones(alerta["texto"], _TEMAS_SEMAFORO), n_alerta,
            _contar_patrones(habitual["texto"], _TEMAS_SEMAFORO), n_habitual,
        )
        odio_a = alerta[alerta["llm_clasif"] == "ODIO"]
        odio_h = habitual[habitual["llm_clasif"] == "ODIO"]
        t_cat = _tabla_crecimiento(
            odio_a["llm_categoria"].value_counts(), len(odio_a),
            odio_h["llm_categoria"].value_counts(), len(odio_h),
            min_n=1,
        ).sort_values("pct", ascending=False)
        titulo_cat = _titulo_categorias(t_cat)
        t_cat.index = [CATEGORIAS_LABELS.get(c, "Otra categoría") for c in t_cat.index]

        texto = diag["texto"]
        crecen = t_colec[t_colec["dif_pp"] >= 2].head(2)
        if not crecen.empty:
            nombres = " y ".join(f"**{k}**" for k in crecen.index)
            texto += f" Los colectivos más señalados respecto a lo habitual son {nombres}."
        _render_diagnostico(texto)

        col_colec, col_cat, col_temas = st.columns(3)
        with col_colec, st.container(border=True):
            _render_panel_comparativo(
                t_colec, _titulo_crecimiento(t_colec, "colectivo"),
                "% de los mensajes con señal de odio que mencionan a cada colectivo.",
            )
        with col_cat, st.container(border=True):
            if odio_a.empty:
                encabezado_grafico("Tipo de odio")
                st.caption(
                    "Todavía no hay mensajes de esta ventana clasificados como odio por "
                    "el clasificador detallado. Vuelve a mirar en uno o dos días."
                )
            else:
                _render_panel_comparativo(
                    t_cat, titulo_cat,
                    f"Reparto de los {fmt_int(len(odio_a))} mensajes ya clasificados como odio.",
                )
                if t_cat.empty:
                    st.caption("Todavía no hay categorías para los mensajes clasificados como odio.")
        with col_temas, st.container(border=True):
            _render_panel_comparativo(
                t_temas, _titulo_crecimiento(t_temas, "tema"),
                "% de los mensajes con señal de odio que tratan cada tema.",
            )

        _render_notas_desglose(cobertura, ini_v, ini_r)


# ------------------------------------------------------------------ #
# Render
# ------------------------------------------------------------------ #

def render_semaforo() -> None:
    col_titulo, col_descargas = st.columns([6, 1])
    with col_titulo:
        _render_section_header(
            "Semáforo diario",
            "Alerta temprana: detecta cada día si la actividad con señal de odio se sale "
            "de lo habitual, antes de la clasificación detallada.",
        )

    df = load_semaforo_diario()
    plataformas = _plataformas_presentes(df)
    if not plataformas:
        st.info("Todavía no hay datos. El semáforo se actualiza con el procesamiento diario.")
        return

    series = {plat: df[df["platform"] == plat].sort_values("fecha") for plat in plataformas}
    franjas = {plat: _ultimos_dias(serie) for plat, serie in series.items()}
    fig = _figura_senal_x(franjas["x"]) if "x" in franjas else None
    tabla = _tabla_tecnica(df[df["platform"].isin(plataformas)])
    with col_descargas:
        render_descargas_menu(
            "semaforo_diario", "Semáforo diario",
            csv_items=[("serie_diaria", tabla)],
            fig_items=[{"title": "Señal de X frente a su umbral", "fig": fig, "kind": "plotly"}],
        )

    for col, plat in zip(st.columns(2), _ORDEN_PLATAFORMAS):
        with col:
            if plat in series:
                ultima = series[plat].iloc[-1]
                card = _plat_card_html(plat, ultima["semaforo_rojo"], ultima["fecha"], ultima["volumen_total"])
            else:
                card = _plat_card_html(plat, None, pd.NaT, None)
            st.markdown(card, unsafe_allow_html=True)

    _render_ultimo_mes(franjas)

    if fig is not None:
        _render_senal_x(franjas["x"], fig)
        _render_desglose_alerta_x(series["x"], franjas["x"])

    with st.expander("Ver el detalle técnico"):
        st.markdown(
            "El semáforo se enciende en rojo cuando la actividad de los últimos "
            "3 días supera en un 50 % o más la media habitual de las tres "
            "semanas anteriores. Es el mismo criterio que usamos para detectar "
            "picos semanales, pero calculado día a día en vez de esperar al "
            "cierre de la semana.\n\n"
            "En X, la alerta se basa en qué proporción de los mensajes el "
            "sistema marca como prioridad alta. En YouTube, la alerta es preliminar "
            "y se basa en el volumen total de mensajes. La tabla muestra porcentajes "
            "para X y medias de mensajes para YouTube."
        )
        st.dataframe(tabla, use_container_width=True, hide_index=True)
