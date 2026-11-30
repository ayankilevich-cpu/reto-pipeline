"""Sección «Buscador y análisis» del dashboard."""

from datetime import datetime
import html
import re
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st

from components.anonimizacion import MENCION_MASCARA
from components.buscador_datos import (
    MEDIO_SIN_NOMBRE, _catalogo_buscador, _load_buscador_agregados,
    _load_buscador_muestra, _patron_cuentas_medios,
)
from components.chart_style import (
    INK, INT_LABEL, MUTED, NAVY, SUBTLE, encabezado_grafico,
    fmt_int, fmt_pct, fmt_proporcion, kpi_tarjetas, nota_fuente,
)
from components.constants import CATEGORIAS_LABELS, PLATFORM_DISPLAY
from components.exports import render_descargas_menu
from components.ui import _anonimizar_texto_mensaje, _render_section_header

_TITULO = "Buscador y análisis"
_INPUT = "buscador_terminos_input"
_TERMINO = "buscador_termino_activo"
_SUGERENCIA = "buscador_sugerencia"
_PAGINA = "buscador_page_idx"
_MADRID = ZoneInfo("Europe/Madrid")
_AZUL_ACERO = "#8AA4BF"
_COLORES_IA = {"Odio": "#A32D2D", "No odio": "#D5DEE8", "Dudoso": "#E8C27A", "Otra clasificación": "#8A94A3"}
_CLASIFICACIONES = {"ODIO": "Odio", "NO_ODIO": "No odio", "DUDOSO": "Dudoso"}
_MESES = (
    "enero", "febrero", "marzo", "abril", "mayo", "junio",
    "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre",
)


def _texto_publico(texto: str, cuentas: re.Pattern) -> str:
    limpio = _anonimizar_texto_mensaje(texto, enmascarar_menciones=True)
    return cuentas.sub(MENCION_MASCARA, limpio)


def _enviar_busqueda() -> None:
    cuentas = _patron_cuentas_medios()
    anterior = st.session_state.get(_TERMINO, "")
    introducido = st.session_state[_INPUT].strip()
    # Permite volver a enviar una búsqueda cuyo texto visible ya está enmascarado.
    if introducido != _texto_publico(anterior, cuentas) or not introducido:
        st.session_state[_TERMINO] = introducido
    st.session_state[_INPUT] = _texto_publico(introducido, cuentas)


def _elegir_sugerencia() -> None:
    if termino := st.session_state.get(_SUGERENCIA):
        st.session_state[_INPUT] = termino
        st.session_state[_TERMINO] = termino
        st.session_state[_SUGERENCIA] = None


def _panel_busqueda():
    with st.container(border=True, key="buscador_panel"):
        with st.form("buscador_form", border=False):
            entrada, buscar = st.columns([6, 1], vertical_alignment="bottom")
            with entrada:
                st.text_input(
                    "Palabra o frase", key=_INPUT, label_visibility="collapsed",
                    placeholder="Busca una palabra o frase, por ejemplo inmigración",
                )
            with buscar:
                st.form_submit_button("Buscar", type="primary", use_container_width=True, on_click=_enviar_busqueda)
        st.pills(
            "Prueba con:", ("okupas", "vivienda", "menas", "feminismo"),
            key=_SUGERENCIA, on_change=_elegir_sugerencia,
        )
        plataforma, categoria, desde, hasta, posible = st.columns(
            [1.25, 1.65, 1, 1, 1.7], vertical_alignment="bottom",
        )
        with plataforma:
            plat = st.segmented_control(
                "Plataforma", ("Todas", "X", "YouTube"), default="Todas", key="buscador_plataforma",
            )
        with categoria:
            cat = st.selectbox(
                "Categoría de odio (IA)", [None, *CATEGORIAS_LABELS],
                format_func=lambda valor: CATEGORIAS_LABELS[valor] if valor else "Todas",
                key="buscador_categoria_filter",
            )
        with desde:
            fd = st.date_input("Desde", value=None, key="buscador_fecha_desde", format="DD/MM/YYYY")
        with hasta:
            fh = st.date_input("Hasta", value=None, key="buscador_fecha_hasta", format="DD/MM/YYYY")
        with posible:
            solo_posible_odio = st.toggle(
                "Solo mensajes con posible odio", key="buscador_posible_odio", value=False,
                help="Mensajes marcados por la IA, por validación humana o por los filtros automáticos de cada plataforma "
                     "(prefiltro en X, filtro de relevancia en YouTube). Es una señal, no una clasificación confirmada.",
            )
    return st.session_state.get(_TERMINO, ""), plat, cat, fd, fh, solo_posible_odio


def _fecha(valor, *, hora: bool = False) -> str:
    if pd.isna(valor):
        return "—"
    marca = pd.Timestamp(valor)
    if marca.tzinfo is not None:
        marca = marca.tz_convert(_MADRID)
    return marca.strftime("%d/%m/%Y %H:%M" if hora else "%d/%m/%Y")


def _plataforma(valor) -> str:
    return PLATFORM_DISPLAY.get(valor, "Otra plataforma")


def _alcance(plataforma, categoria, desde, hasta, solo_posible_odio: bool) -> None:
    if desde:
        periodo = f"Desde {_fecha(desde)}"
        if hasta:
            periodo += f" hasta {_fecha(hasta)}"
    elif hasta:
        periodo = f"Hasta {_fecha(hasta)}"
    else:
        periodo = "Todo el período"
    partes = [periodo]
    partes.append(plataforma if plataforma and plataforma != "Todas" else "todas las plataformas")
    partes.append(CATEGORIAS_LABELS[categoria] if categoria else "todas las categorías")
    if categoria:
        partes.append("solo mensajes clasificados por la IA")
    if solo_posible_odio:
        partes.append("solo mensajes con posible odio")
    st.markdown(f'<p style="font-size:13px;color:{MUTED}">{" · ".join(map(html.escape, partes))}</p>', unsafe_allow_html=True)


def _respuesta(termino: str, datos: dict) -> None:
    total = datos["total"]
    plataformas = datos["plataformas"]
    n_x = plataformas.get("x", 0)
    n_yt = plataformas.get("youtube", 0)
    coletilla = ", sobre todo en YouTube" if n_yt / total > .60 else ", sobre todo en X" if n_x / total > .60 else ""
    primera, ultima = _fecha(datos["primera_fecha"]), _fecha(datos["ultima_fecha"])
    periodo = f" entre el {primera} y el {ultima}" if primera != "—" else ""
    medios = datos["medios"]
    visible = html.escape(_texto_publico(termino, _patron_cuentas_medios()) or "término oculto")
    st.markdown(
        f'<p style="font-size:22px;font-weight:600;color:{INK}">«<mark style="background:#FFF1C2;color:{INK}">{visible}</mark>» '
        f'aparece en {fmt_int(total)} {"comentario" if total == 1 else "comentarios"} de '
        f'{fmt_int(medios)} {"medio" if medios == 1 else "medios"}{periodo}{coletilla}.</p>',
        unsafe_allow_html=True,
    )


def _cifras(datos: dict, solo_posible_odio: bool) -> None:
    total = datos["total"]
    plataformas = datos["plataformas"]
    concentracion = f"el primero concentra el {fmt_pct(100 * datos['por_medio'][0]['n'] / total)}" if total else ""
    cobertura_ia = fmt_pct(100 * datos["clasificados"] / total) if total else fmt_pct(0)
    primero, ultimo = _fecha(datos["primera_fecha"]), _fecha(datos["ultima_fecha"])
    total_base = datos["total_sin_posible_odio"]
    n_posible = datos["posible_odio"]
    cuota = fmt_pct(100 * n_posible / total_base) if total_base else fmt_pct(0)
    tarjeta_posible = (
        ("Sobre el total", cuota, f"de {fmt_int(total_base)}")
        if solo_posible_odio else ("Con posible odio", fmt_int(n_posible), f"{cuota} de las menciones")
    )
    with st.container(key="buscador_cifras"):
        kpi_tarjetas([
            ("Menciones", fmt_int(total), f"{fmt_int(plataformas.get('youtube', 0))} en YouTube · {fmt_int(plataformas.get('x', 0))} en X"),
            ("Medios", fmt_int(datos["medios"]), concentracion),
            ("Período", f"{primero} – {ultimo}" if primero != "—" else "—", "primera y última mención"),
            ("Clasificados por IA", fmt_int(datos["clasificados"]), f"{cobertura_ia} de las menciones" if total else ""),
            tarjeta_posible,
        ], color_detalle=MUTED)


def _evolucion(semanas: list[dict]) -> go.Figure | None:
    with st.container(border=True):
        if not semanas:
            encabezado_grafico("Evolución de menciones", "Los resultados no tienen fecha.")
            return None
        pico = max(semanas, key=lambda fila: fila["n"])
        encabezado_grafico(
            f"Las menciones alcanzaron su máximo la semana del {_fecha(pico['semana'])} ({fmt_int(pico['n'])})",
            "Menciones por semana (de lunes a domingo).",
        )
        fig = go.Figure(go.Bar(
            x=[fila["semana"] for fila in semanas],
            y=[fila["n"] for fila in semanas],
            marker_color=[NAVY if fila is pico else _AZUL_ACERO for fila in semanas],
            customdata=[[_fecha(fila["semana"]), fmt_int(fila["n"])] for fila in semanas],
            hovertemplate="Semana del %{customdata[0]} · %{customdata[1]} menciones<extra></extra>",
        ))
        fig.add_annotation(x=pico["semana"], y=pico["n"], text=fmt_int(pico["n"]),
                           showarrow=False, yshift=10, font=dict(color=NAVY))
        fig.update_layout(
            height=260, margin=dict(l=8, r=12, t=16, b=14), separators=",.", showlegend=False,
            xaxis=dict(type="date", tickformat="%d/%m/%Y"),
            yaxis=dict(range=[0, pico["n"] * 1.2], tickformat=",.0f"),
        )
        st.plotly_chart(fig, use_container_width=True, theme=None, key="buscador_evolucion")
        return fig


def _barras_html(items: list[tuple[str, str, int]], primero: str, resto: str) -> None:
    if not items:
        return
    maximo = items[0][2]
    filas = []
    for i, (nombre, detalle, n) in enumerate(items):
        titulo = html.escape(nombre)
        if detalle:
            titulo += f' <span style="color:{SUBTLE};font-size:11.5px">{html.escape(detalle)}</span>'
        color = primero if i == 0 else resto
        filas.append(
            f'<div style="color:{INK};margin:7px 0"><div style="font-size:13px">{titulo}</div>'
            '<div style="display:flex;align-items:center;gap:7px">'
            f'<div style="height:7px;width:{100 * n / maximo:.4f}%;background:{color};border-radius:4px"></div>'
            f'<span style="flex:none;font-size:12px;color:{MUTED}">{fmt_int(n)}</span></div></div>'
        )
    st.markdown("".join(filas), unsafe_allow_html=True)


def _medios(medios: list[dict], total: int) -> go.Figure:
    items = [(fila["medio"], _plataforma(fila["plataforma"]), fila["n"]) for fila in medios[:10]]
    nombre, plataforma, menciones = items[0]
    with st.container(border=True):
        encabezado_grafico(
            f"{nombre} ({plataforma}) concentra {fmt_proporcion(100 * menciones / total)} de las menciones",
            "Los 10 medios con más menciones del término.",
        )
        _barras_html(items, NAVY, _AZUL_ACERO)
    nombres = [html.escape(f"{nombre} ({plat})") for nombre, plat, _ in items]
    fig = go.Figure(go.Bar(
        x=[n for _, _, n in items], y=nombres, orientation="h",
        marker_color=[NAVY] + [_AZUL_ACERO] * (len(items) - 1),
        text=[fmt_int(n) for _, _, n in items], textposition="outside", cliponaxis=False,
        hovertemplate="%{y} · %{text} menciones<extra></extra>",
    ))
    fig.update_layout(
        height=max(300, len(items) * 29), margin=dict(l=12, r=24, t=12, b=10), separators=",.",
        xaxis=dict(range=[0, menciones * 1.22], tickformat=",.0f"),
        yaxis=dict(type="category", categoryorder="array", categoryarray=nombres,
                   autorange="reversed", automargin=True),
    )
    return fig


def _etiqueta_clasificacion(valor) -> str:
    return _CLASIFICACIONES.get(valor, "Otra clasificación") if pd.notna(valor) else ""


def _barra_clasificados(clases: dict, total: int) -> None:
    recuentos = {label: 0 for label in _COLORES_IA}
    for clave, n in clases.items():
        recuentos[_etiqueta_clasificacion(clave)] += n
    segmentos, leyenda = [], []
    for etiqueta, n in recuentos.items():
        if not n:
            continue
        pct = 100 * n / total
        color = _COLORES_IA[etiqueta]
        texto = f"{etiqueta} · {fmt_int(n)} ({fmt_pct(pct)})"
        segmentos.append(f'<span title="{texto}" style="width:{pct:.6f}%;background:{color}"></span>')
        leyenda.append(f'<span><span style="display:inline-block;width:9px;height:9px;background:{color}"></span> {texto}</span>')
    st.markdown(
        '<div style="display:flex;height:14px;overflow:hidden;border-radius:5px">' + "".join(segmentos) + '</div>'
        f'<div style="display:flex;flex-wrap:wrap;gap:4px 12px;margin:6px 0;color:{MUTED};font-size:12px">'
        + "".join(leyenda) + '</div>',
        unsafe_allow_html=True,
    )


def _intensidad(valor) -> None:
    if valor is None:
        return
    niveles = dict(zip(map(int, INT_LABEL), ("leve", "ofensivo", "hostil")))
    nivel = float(valor)
    if nivel.is_integer():
        etiqueta = niveles[int(nivel)]
    else:
        inferior = int(nivel)
        etiqueta = f"entre {niveles[inferior]} y {niveles[inferior + 1]}"
    cifra = f"{nivel:.1f}".replace(".", ",")
    st.markdown(f'<p style="color:{INK}">Intensidad media del odio: <b>{cifra} sobre 3</b> ({etiqueta}).</p>', unsafe_allow_html=True)


def _aviso_cobertura(datos: dict, cobertura: float) -> None:
    if cobertura >= 30 and datos["clasificados"] >= 50:
        return
    notas = ", casi todo de YouTube" if (datos["pct_youtube_clasificados"] or 0) > 80 else ""
    ultima = datos["ultimo_clasificado"]
    if ultima and (datetime.now(_MADRID).date() - ultima.astimezone(_MADRID).date()).days > 30:
        # Usa el mes siguiente como límite para incluir todo el último mes observado.
        mes_siguiente = ultima.astimezone(_MADRID).date().replace(day=1) + pd.offsets.MonthBegin()
        notas += f" y anterior a {_MESES[mes_siguiente.month - 1]} de {mes_siguiente.year}"
    st.markdown(
        '<p style="background:#FDF6E7;border:1px solid #F1DFB5;border-radius:8px;padding:9px 11px;'
        f'color:{INK};font-size:13px">Solo el {fmt_pct(cobertura)} de las menciones está clasificado'
        f'{notas}. Tómalo como orientativo.</p>', unsafe_allow_html=True,
    )


def _ia(datos: dict) -> None:
    n = datos["clasificados"]
    with st.container(border=True):
        if not n:
            encabezado_grafico("Qué dice la IA", "Ninguna mención ha sido clasificada por la IA.")
            return
        pct = 100 * datos["clasificaciones"].get("ODIO", 0) / n
        encabezado_grafico(
            f"De los mensajes clasificados por la IA, {fmt_proporcion(pct)} son odio",
            f"Solo sobre los {fmt_int(n)} mensajes que la IA ha clasificado.",
        )
        _barra_clasificados(datos["clasificaciones"], n)
        if categorias := datos["categorias"]:
            st.markdown(f'<p style="font-weight:600;color:{INK};margin-top:12px">Tipo de odio</p>', unsafe_allow_html=True)
            cuentas = {}
            for clave, total in categorias.items():
                label = CATEGORIAS_LABELS.get(clave, "Otra categoría")
                cuentas[label] = cuentas.get(label, 0) + total
            items = [(label, "", total) for label, total in sorted(cuentas.items(), key=lambda p: (-p[1], p[0]))]
            _barras_html(items, "#A32D2D", "#D98C86")
        _intensidad(datos["intensidad"])
        _aviso_cobertura(datos, 100 * n / datos["total"])


def _muestra_publica(df: pd.DataFrame) -> pd.DataFrame:
    cuentas = _patron_cuentas_medios()
    return pd.DataFrame({
        "Plataforma": df["platform"].map(_plataforma),
        "Medio": df["source_media"].map(_catalogo_buscador()).fillna(MEDIO_SIN_NOMBRE),
        "Fecha": df["created_at"].map(lambda valor: _fecha(valor, hora=True)),
        "Texto anonimizado": df["content_original"].fillna("").map(lambda texto: _texto_publico(texto, cuentas)),
        "Clasificación IA": df["clasificacion_principal"].map(_etiqueta_clasificacion),
        "Categoría": df["categoria_odio_pred"].map(lambda valor: CATEGORIAS_LABELS.get(valor, "Otra categoría") if pd.notna(valor) else ""),
        "Intensidad": df["intensidad_pred"].map(lambda valor: str(valor) if str(valor) in INT_LABEL else ""),
        "Posible odio": df["posible_odio"],
    })


def _resaltar(texto: str, patron: re.Pattern) -> str:
    # Escapa tanto los fragmentos ordinarios como las coincidencias antes de insertar el HTML.
    partes = patron.split(texto)
    return "".join(f'<mark style="background:#FFF1C2">{html.escape(p)}</mark>' if i % 2 else html.escape(p)
                   for i, p in enumerate(partes))


def _tarjeta_mensaje(row: dict, patron: re.Pattern) -> str:
    etiquetas = {
        "Odio": ("#F8E5E3", "#A32D2D"),
        "No odio": ("#E7F3EC", "#2F6B45"),
        "Dudoso": ("#FDF6E7", "#5C4519"),
    }
    clasificacion = row["Clasificación IA"]
    marca = ""
    if clasificacion:
        fondo, color = etiquetas.get(clasificacion, ("#EEF1F5", MUTED))
        marca = f' <span style="color:{color};background:{fondo};padding:2px 6px;border-radius:5px">{clasificacion} (IA)</span>'
    if row["Posible odio"] and clasificacion != "Odio":
        marca += ' <span style="color:#8A5A00;background:#FDF0E0;padding:2px 6px;border-radius:5px">Posible odio</span>'
    return (
        '<div class="buscador-mensaje" style="border:1px solid #E3E8EF;border-radius:9px;padding:10px 12px;margin:7px 0">'
        f'<div style="color:{MUTED};font-size:12px"><span style="background:#EEF1F5;padding:2px 6px;border-radius:5px">'
        f'{html.escape(row["Plataforma"])}</span> · <b>{html.escape(row["Medio"])}</b> · {row["Fecha"]}{marca}</div>'
        f'<div style="color:{INK};margin-top:5px;overflow-wrap:anywhere">{_resaltar(row["Texto anonimizado"], patron)}</div></div>'
    )


def _mover_pagina(paso: int) -> None:
    st.session_state[_PAGINA] += paso


def _mensajes(muestra: pd.DataFrame, termino: str, filtros: tuple) -> None:
    with st.container(border=True):
        titulo, selector = st.columns([3, 2])
        with titulo:
            encabezado_grafico("Mensajes más recientes", f"Anonimizados: las menciones a personas aparecen como {MENCION_MASCARA}.")
        with selector:
            modo = st.segmented_control(
                "Mensajes", ("Todos", "Posible odio", "Odio (IA)"), default="Todos",
                key="buscador_modo_mensajes", label_visibility="collapsed",
            ) or "Todos"
        alcance = filtros + (modo,)
        if st.session_state.get("buscador_lista_filtros") != alcance:
            st.session_state["buscador_lista_filtros"] = alcance
            st.session_state[_PAGINA] = 0
        if modo == "Posible odio":
            muestra = muestra[muestra["Posible odio"]]
        elif modo == "Odio (IA)":
            muestra = muestra[muestra["Clasificación IA"] == "Odio"]
        visibles = muestra.head(50)
        if visibles.empty:
            st.caption("No hay mensajes de este tipo en la muestra.")
            return
        paginas = (len(visibles) + 9) // 10
        pagina = min(st.session_state[_PAGINA], paginas - 1)
        st.session_state[_PAGINA] = pagina
        anterior, indice, siguiente = st.columns([1, 3, 1])
        anterior.button("◀ Anterior", key="buscador_prev", disabled=pagina == 0, on_click=_mover_pagina, args=(-1,))
        indice.markdown(f'<p style="text-align:center;color:{MUTED}">Página {pagina + 1} de {paginas}</p>', unsafe_allow_html=True)
        siguiente.button("Siguiente ▶", key="buscador_next", disabled=pagina + 1 == paginas, on_click=_mover_pagina, args=(1,))
        patron = re.compile(f"({re.escape(termino)})", re.IGNORECASE)
        for row in visibles.iloc[pagina * 10:pagina * 10 + 10].to_dict("records"):
            st.markdown(_tarjeta_mensaje(row, patron), unsafe_allow_html=True)


def _descargas(muestra: pd.DataFrame, datos: dict, evolucion, medios) -> None:
    export = muestra.drop(columns="Posible odio")
    # Evita que una hoja de cálculo interprete un comentario como fórmula.
    export["Texto anonimizado"] = export["Texto anonimizado"].map(
        lambda texto: "'" + texto if texto.startswith(("=", "+", "-", "@")) else texto,
    )
    semanal = pd.DataFrame([
        {"Semana (lunes)": _fecha(fila["semana"]), "Menciones": fmt_int(fila["n"])}
        for fila in datos["semanas"]
    ])
    por_medio = pd.DataFrame([
        {"Medio": fila["medio"], "Plataforma": _plataforma(fila["plataforma"]), "Menciones": fmt_int(fila["n"])}
        for fila in datos["por_medio"]
    ])
    render_descargas_menu(
        "buscador", _TITULO,
        [("mensajes_recientes", export), ("serie_semanal", semanal), ("menciones_por_medio", por_medio)],
        [{"title": "Evolución semanal", "fig": evolucion, "kind": "plotly"},
         {"title": "Menciones por medio", "fig": medios, "kind": "plotly"}],
        bajo_demanda=True,
    )


def render_buscador_terminos() -> None:
    cabecera, descargas = st.columns([6, 1])
    with cabecera:
        _render_section_header(
            _TITULO,
            "Busca una palabra o frase en los comentarios a medios monitorizados y obtén cuándo aparece, dónde y qué dice la IA. "
            "Los mensajes se muestran anonimizados.",
        )
    with descargas:
        # Retira el menú anterior mientras se prepara la búsqueda activa.
        menu = st.empty()
    st.html(
        '<style>.st-key-buscador_panel{background:#F8FAFC;border:1px solid #E3E8EF;border-radius:12px}'
        '.st-key-buscador_cifras div[style*="white-space:nowrap"]{white-space:normal!important}</style>'
    )
    termino, plataforma, categoria, desde, hasta, solo_posible_odio = _panel_busqueda()
    filtros = (termino, {"X": "x", "YouTube": "youtube"}.get(plataforma), categoria, desde, hasta)
    alcance = filtros + (solo_posible_odio,)
    if st.session_state.get("buscador_filtros") != alcance:
        st.session_state["buscador_filtros"] = alcance
        st.session_state[_PAGINA] = 0
    if not termino:
        st.markdown(f'<p style="color:{MUTED}">Introduce una palabra o frase para empezar.</p>', unsafe_allow_html=True)
        return
    if desde and hasta and desde > hasta:
        st.warning("La fecha desde no puede ser posterior a la fecha hasta.")
        return
    try:
        with st.spinner("Buscando comentarios…"):
            datos = _load_buscador_agregados(*filtros, solo_posible_odio=solo_posible_odio)
            muestra = (
                _load_buscador_muestra(*filtros, limite=5000, solo_posible_odio=solo_posible_odio)
                if datos["total"] else None
            )
    except (psycopg2.Error, pd.errors.DatabaseError):
        st.warning("La búsqueda no está disponible en este momento. Inténtalo de nuevo en unos minutos.")
        return
    if datos["total"]:
        _respuesta(termino, datos)
    _alcance(plataforma, categoria, desde, hasta, solo_posible_odio)
    if muestra is None:
        if solo_posible_odio and datos["total_sin_posible_odio"]:
            _cifras(datos, solo_posible_odio)
        st.info("No se encontraron mensajes para los filtros seleccionados.")
        return

    _cifras(datos, solo_posible_odio)
    evolucion = _evolucion(datos["semanas"])
    col_medios, col_ia = st.columns(2)
    with col_medios:
        medios = _medios(datos["por_medio"], datos["total"])
    with col_ia:
        _ia(datos)
    publica = _muestra_publica(muestra)
    _mensajes(publica, termino, alcance)
    with menu.container():
        _descargas(publica, datos, evolucion, medios)
    nota_fuente(
        "Fuente: ReTo · Fundación CIEDES. Búsqueda en los comentarios de los medios monitorizados. "
        "Las cifras incluyen todos los resultados; la lista y el CSV, hasta 5.000 mensajes, los más recientes. "
        "La cobertura del filtro de YouTube es parcial: solo una parte de los comentarios ha pasado por él."
    )
