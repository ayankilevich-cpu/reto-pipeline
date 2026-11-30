"""Estilo institucional de gráficos (opción B): helpers editoriales reutilizables."""
from __future__ import annotations

import html
from typing import Iterable, List, Optional

import streamlit as st

INK = "#14202E"
MUTED = "#5B6675"
SUBTLE = "#7A8699"
NEUTRAL = "#C9D1DB"       # barras sin destacar
ACCENT = "#C0392B"        # rojo ReTo: solo para lo que importa
NAVY = "#1F4E79"          # referencias (medias, umbrales)
FUENTE_RETO = "Fuente: ReTo · Fundación CIEDES."

INT_COLOR = {"1": "#F4C7C3", "2": "#E0726A", "3": "#A32D2D"}
INT_LABEL = {"1": "Baja (1)", "2": "Media (2)", "3": "Alta (3)"}


def fmt_int(n) -> str:
    """Entero con punto de miles (siempre, también 4 cifras)."""
    try:
        return f"{int(n):,}".replace(",", ".")
    except (TypeError, ValueError):
        return "—"


def fmt_pct(v, dec: int = 1) -> str:
    try:
        return f"{float(v):.{dec}f}".replace(".", ",") + " %"
    except (TypeError, ValueError):
        return "—"


def fmt_proporcion(v: float) -> str:
    """Expresa en palabras las proporciones cercanas a fracciones habituales."""
    if 30 <= v <= 36:
        return "un tercio"
    if 23 <= v <= 27:
        return "una cuarta parte"
    if 47 <= v <= 53:
        return "la mitad"
    if 72 <= v <= 78:
        return "tres de cada cuatro"
    return fmt_pct(v)


def etiqueta_doble(principal: str, detalle: str) -> str:
    """Tick de eje en dos líneas: nombre en negrita y un dato secundario en gris."""
    return (
        f"<b>{html.escape(str(principal))}</b><br>"
        f"<span style='color:{SUBTLE};font-size:11px'>{html.escape(str(detalle))}</span>"
    )


def colores_destacados(claves: Iterable, destacar: Iterable,
                       color: str = ACCENT, base: str = NEUTRAL) -> List[str]:
    destacar = set(destacar)
    return [color if k in destacar else base for k in claves]


def encabezado_grafico(titulo: str, subtitulo: Optional[str] = None) -> None:
    """Título-conclusión + subtítulo encima del gráfico (HTML: hace salto de línea solo)."""
    sub = (
        f"<p style='margin:2px 0 4px;font-size:13px;color:{MUTED}'>"
        f"{html.escape(subtitulo)}</p>" if subtitulo else ""
    )
    st.markdown(
        f"<div style='margin-top:6px'>"
        f"<p style='margin:0;font-size:18px;font-weight:600;line-height:1.3;color:{INK}'>"
        f"{html.escape(titulo)}</p>{sub}</div>",
        unsafe_allow_html=True,
    )


def nota_fuente(texto: str = FUENTE_RETO, *, font_size: float = 12) -> None:
    st.markdown(
        f"<p style='margin:-4px 0 12px;font-size:{font_size}px;color:{SUBTLE}'>"
        f"{html.escape(texto)}</p>",
        unsafe_allow_html=True,
    )


def tarjeta():
    """Contenedor con borde institucional (card)."""
    return st.container(border=True)


def kpi_tarjetas(
    items,
    destacar_primero: bool = True,
    value_colors: Optional[List[str]] = None,
    *,
    color_detalle: str = ACCENT,
    detail_colors: Optional[List[str]] = None,
    wrap_values: bool = False,
) -> None:
    """Renderiza tarjetas KPI con colores independientes para el valor y el detalle."""
    cards = []
    for i, (lab, val, det) in enumerate(items):
        hi = destacar_primero and i == 0
        vc = (value_colors[i] if value_colors and i < len(value_colors) and value_colors[i] else (NAVY if hi else INK))
        detalle_color = detail_colors[i] if detail_colors and i < len(detail_colors) else color_detalle
        ajuste_valor = "white-space:normal;overflow-wrap:anywhere" if wrap_values else "white-space:nowrap"
        det_html = (
            f"<div style='font-size:13px;color:{detalle_color};margin-top:2px;font-weight:500'>"
            f"{html.escape(det)}</div>" if det else ""
        )
        cards.append(f"<div style='border:1px solid {'#C9D8E8' if hi else '#E3E8EF'};background:{'#F7FAFD' if hi else '#FFFFFF'};border-radius:12px;padding:16px 18px'><div style='font-size:13px;color:{MUTED}'>{html.escape(lab)}</div><div style='font-size:30px;font-weight:700;letter-spacing:-0.02em;margin-top:4px;color:{vc};font-variant-numeric:tabular-nums;{ajuste_valor}'>{html.escape(val)}</div>{det_html}</div>")
    st.markdown("<div style='display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:14px'>" + "".join(cards) + "</div>", unsafe_allow_html=True)


def linea_actividad(texto: str) -> None:
    """Frase de actividad reciente con punto verde."""
    st.markdown(
        f"<p style='display:flex;align-items:center;gap:8px;font-size:14px;color:{MUTED};margin:12px 0 26px'>"
        "<span style='width:8px;height:8px;border-radius:50%;background:#2F855A;flex:none;"
        "display:inline-block'></span>"
        f"<span>{html.escape(texto)}</span></p>",
        unsafe_allow_html=True,
    )
