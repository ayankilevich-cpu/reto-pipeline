"""Portada institucional y cifras agregadas del proyecto ReTo."""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from html import escape
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st
import streamlit.components.v1 as components
from streamlit.runtime.scriptrunner import add_script_run_ctx, get_script_run_ctx

from components.auth import _get_sections_for_role
from components.buscador_datos import load_medios_con_datos
from components.chart_style import INK, MUTED, NAVY, SUBTLE, fmt_int, fmt_pct
from components.constants import PLATFORM_DISPLAY
from components.db_helpers import load_youtube_recorrido
from components.layout import ir_a_seccion
from components.ui import _logo_data_uri, _reto_asset_file
from db_utils import postgres_configured
from secciones.analisis_contextual import _es_alerta, _preparar_serie_semanal, load_analisis_semanal
from secciones.categorias_odio import load_llm_stats
from secciones.delitos_odio import load_crime_totals
from secciones.panel_general import load_embudo, load_gold_stats
from secciones.semaforo_diario import _ORDEN_PLATAFORMAS, _norm_semaforo, load_semaforo_diario

_LOG = logging.getLogger(__name__)
_MADRID = ZoneInfo("Europe/Madrid")
_TITULAR = "Una red para abordar el odio en la conversación digital"
_GUION = "—"
_CSS = " ".join(Path(__file__).with_suffix(".css").read_text(encoding="utf-8").splitlines())
_ESTADOS_SEMAFORO = {False: ("Normal", "normal"), True: ("Alerta", "alerta"), None: ("Sin datos", "sin-datos")}

_TARJETAS = (
    ("Panel general", "Panel general", "La foto completa: volumen, odio detectado y su evolución.", "Empieza aquí",
     '<path d="M3 3v18h18M8 16v-4m5 4V8m5 8V5"/>'),
    ("Categorías de odio (LLM)", "Categorías de odio", "Qué tipo de odio predomina y con qué intensidad.", "Clasificación por IA",
     '<path d="M3 4h8l10 10-7 7L3 10z"/><circle cx="7.5" cy="8" r="1"/>'),
    ("Ranking de medios", "Ranking de medios", "En qué medios aparece más odio en los comentarios.", "X y YouTube",
     '<path d="M5 19v-6h4v6m1 0V5h4v14m1 0V9h4v10M3 19h18"/>'),
    ("Análisis contextual", "Análisis contextual", "Cada semana: alertas, colectivos atacados y temas.", "Resumen semanal",
     '<rect x="4" y="3" width="16" height="18" rx="2"/><path d="M8 8h8m-8 4h8m-8 4h5"/>'),
    ("Semáforo diario", "Semáforo diario", "Alerta temprana ante cambios en la señal de odio en X.", "Actualización diaria",
     '<rect x="7" y="2" width="10" height="20" rx="3"/><path d="M12 7h.01M12 12h.01M12 17h.01" stroke-width="3"/>'),
    ("Términos frecuentes", "Términos frecuentes", "Las palabras de odio más repetidas, por familias.", "Mapa, nube y ranking",
     '<path d="M4 5h16M4 10h12M4 15h16M4 20h8"/>'),
    ("Buscador y Análisis", "Buscador y análisis", "Busca una palabra y mira cuándo, dónde y qué dice la IA.", "Para investigar",
     '<circle cx="10.5" cy="10.5" r="5.5"/><path d="m15 15 5 5"/>'),
    ("Dataset Gold", "Dataset validado", "Los mensajes revisados uno a uno por el equipo.", "Revisión humana",
     '<rect x="4" y="3" width="16" height="18" rx="2"/><path d="m8 12 3 3 5-6"/>'),
    ("Delitos de odio (oficial)", "Delitos de odio (oficial)", "Las cifras de Interior y de la Fiscalía, año a año.", "Datos oficiales",
     '<path d="M12 3v17m-5 1h10M4 7h16M5 8l-3 6h6l-3-6zm14 0-3 6h6l-3-6z"/>'),
)
_PASOS = (
    ("Recogida", "Mensajes públicos de X y comentarios en canales de YouTube de medios."),
    ("Limpieza y anonimización", "Se eliminan identidades y se normaliza el texto."),
    ("Detección", "Diccionario de términos y modelos de IA señalan el posible odio."),
    ("Revisión humana", "El equipo valida una muestra: odio, categoría e intensidad."),
    ("Análisis", "Paneles, alertas y cruce con las estadísticas oficiales."),
)
_PRINCIPIOS = (
    "Procesos documentados", "Flujos auditables", "Identidades anonimizadas",
    "Cumplimiento normativo", "Cruce con datos oficiales", "Mejora continua",
)
_SOCIOS = (
    ("CIFAL Málaga", "Coordinación", "02_cifal.png", "CIFAL"),
    ("Fundación CIEDES", "Investigación y datos", "01_ciedes.png", "CIEDES"),
    ("Movimiento Contra la Intolerancia (MCI)", "Concienciación y apoyo a víctimas", "06_mci.png", "MCI"),
    ("Colegio Profesional de Periodistas de Andalucía (CPPA)", "Ética en medios", "04_cppa.png", "CPPA"),
    ("Comité Olímpico Español (COE)", "Deporte e inclusión", "05_coe.png", "COE"),
    ("Asociación La Guajira", "Cultura y arte", "03_laguajira.png", "LG"),
)


def _leer(loader):
    try:
        if postgres_configured():
            return loader()
    except Exception as exc:
        _LOG.warning("Portada: fallo en %s (%s)", loader.__name__, type(exc).__name__)
    return None


def _semaforo_diario():
    dias = load_semaforo_diario()
    estados = {}
    for plataforma in _ORDEN_PLATAFORMAS:
        try:
            serie = dias.loc[dias["platform"].eq(plataforma) & dias["fecha"].notna()].sort_values("fecha")
            if not serie.empty:
                ultimo = serie.iloc[-1]
                estados[plataforma] = _norm_semaforo(ultimo["semaforo_rojo"]), ultimo["fecha"].date()
        except Exception as exc:
            _LOG.warning("Portada: fallo en el semáforo de %s (%s)", plataforma, type(exc).__name__)
    return estados


def _ultima_semana_x():
    semanas = _preparar_serie_semanal(load_analisis_semanal())
    if not semanas.empty:
        semanas = semanas.loc[semanas["semana_fin"] < pd.Timestamp(datetime.now(_MADRID).date())]
    if semanas.empty:
        return None
    semana = semanas.iloc[-1]
    porcentaje, umbral = semana["pct_odio"], semana.get("umbral_spike_pct")
    if pd.isna(porcentaje):
        return None
    detalle = f"{semana['semana_inicio']:%d/%m}–{semana['semana_fin']:%d/%m}"
    if pd.notna(umbral):
        detalle += f" · umbral de alerta {fmt_pct(umbral, 2)}"
    alerta = _es_alerta(semana, float("inf"))
    return fmt_pct(porcentaje, 2), detalle, "semana-alerta" if alerta else ""


def _ultima_clasificacion_x():
    datos = load_llm_stats()
    fecha = datos["ultima_fecha_x"]
    return (datos["agregados_ultima_x"], fecha.strftime("%d/%m/%Y")) if pd.notna(fecha) else None


def _delitos_interior():
    totales = load_crime_totals().groupby("year")["crimes_total"].sum(min_count=1).dropna()
    if totales.empty:
        return None
    anio = int(totales.index[-1])
    cantidad, anterior = totales.loc[anio], totales.get(anio - 1)
    detalle = "Ministerio del Interior"
    if anterior:
        variacion = 100 * (cantidad - anterior) / anterior
        signo = "▲ " if variacion > 0 else "▼ " if variacion < 0 else ""
        detalle += f" · {signo}{fmt_pct(abs(variacion))} sobre {anio - 1}"
    return anio, fmt_int(cantidad), detalle


def _mensajes_x():
    embudo = load_embudo(None, None)
    return int(embudo.loc[embudo["platform"].isin(("x", "twitter")), "procesados"].sum())


def _comentarios_youtube():
    return load_youtube_recorrido()["total"]


def _mensajes_validados():
    return load_gold_stats()["total_gold"]


def _svg(contenido):
    return f'<svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">{contenido}</svg>'


def _cabecera_bloque(titulo, subtitulo, ancla=""):
    atributo = f' id="{ancla}"' if ancla else ""
    st.markdown(f'<div class="portada-titulo"{atributo}><h2>{titulo}</h2><p>{subtitulo}</p></div>', unsafe_allow_html=True)


def _render_intro():
    st.markdown(
        '<span class="portada-chip">Red de Tolerancia · Proyecto europeo CERV</span>'
        f'<h1 class="portada-titular">{_TITULAR}</h1>'
        '<p class="portada-entradilla">Sociedad civil, medios e instituciones trabajamos juntos frente al discurso de odio. A través del análisis de perfiles de redes sociales como X e Youtube de medios de comunicación andaluces, analizamos la conversación digital para identificar patrones comunes de mensajes hostiles. Luego, un equipo experto revisa los casos y los contrasta con los datos oficiales de delitos.</p>',
        unsafe_allow_html=True,
    )
    with st.container(horizontal=True, gap="small"):
        if st.button("Explorar los datos", type="primary"):
            ir_a_seccion("Panel general")
        if st.button("Conocer el proyecto"):
            st.session_state["_portada_metodo"] = st.session_state.get("_portada_metodo", 0) + 1
            st.session_state["_portada_ir_al_metodo"] = True
            st.rerun()


def _fila_pulso(nombre, datos):
    valor, detalle, clase = datos or (_GUION, "", "")
    return (
        f'<div class="portada-fila"><div class="portada-dato"><span>{escape(nombre)}</span>'
        f'<small>{escape(detalle)}</small></div><strong class="{clase}">{escape(valor)}</strong></div>'
    )


def _fila_semaforo(estados):
    estados_html, fechas = [], []
    for plataforma in _ORDEN_PLATAFORMAS:
        rojo, fecha = estados.get(plataforma, (None, None))
        fechas.append(fecha)
        nombre = PLATFORM_DISPLAY[plataforma]
        texto, clase = _ESTADOS_SEMAFORO[rojo]
        preliminar = '<small class="portada-preliminar">preliminar</small>' if plataforma == "youtube" else ""
        estados_html.append(
            f'<span class="portada-estado {clase}"><span>{nombre} '
            f'<span class="portada-estado-valor">{texto}</span> {preliminar}</span></span>'
        )
    if fechas[0] == fechas[1]:
        detalle = fechas[0].strftime("%d/%m/%Y") if fechas[0] else _GUION
    else:
        detalle = " · ".join(
            f"{PLATFORM_DISPLAY[plataforma]} {fecha.strftime('%d/%m') if fecha else _GUION}"
            for plataforma, fecha in zip(_ORDEN_PLATAFORMAS, fechas)
        )
    return (
        '<div class="portada-fila portada-fila-semaforo"><div class="portada-dato"><span>Semáforo diario</span>'
        f'<small>Último día con datos: {detalle}</small></div>'
        f'<div class="portada-estados">{"".join(estados_html)}</div></div>'
    )


def _render_pulso(pulso, clasificacion):
    clasificados = (
        (fmt_int(clasificacion[0]), f"Mensajes de X clasificados por IA el {clasificacion[1]}", "")
        if clasificacion is not None else None
    )
    delitos = pulso["delitos"].result()
    titulo_delitos = f"Delitos de odio conocidos en {delitos[0]}" if delitos else "Delitos de odio conocidos"
    estados = pulso["semaforo"].result() or {}
    hay_alerta = any(rojo is True for rojo, _ in estados.values())
    filas = (
        _fila_semaforo(estados),
        _fila_pulso("Odio en X la última semana", pulso["semana"].result()),
        _fila_pulso("Última clasificación", clasificados),
        _fila_pulso(titulo_delitos, (delitos[1], delitos[2], "") if delitos else None),
    )
    with st.container(key="portada-pulso"):
        st.markdown(f'<div class="portada-pulso-titulo">El pulso de hoy</div>{"".join(filas)}', unsafe_allow_html=True)
        enlace = "Ver qué disparó la alerta →" if hay_alerta else "Ver el semáforo diario →"
        if st.button(enlace, type="tertiary"):
            ir_a_seccion("Semáforo diario")


def _render_cifras(x, youtube, medios, validados, clasificacion):
    total = fmt_int(x + youtube) if x is not None and youtube is not None else _GUION
    cifras = (
        (total, "mensajes recogidos", f"{fmt_int(x)} de X · {fmt_int(youtube)} de YouTube"),
        (fmt_int(medios), "medios andaluces en la muestra", "analizados por el proyecto"),
        (fmt_int(validados), "mensajes validados", "por el equipo, uno a uno"),
        (clasificacion[1] if clasificacion else _GUION, "última actualización", "clasificación de mensajes de X"),
    )
    tarjetas = "".join(
        f'<div class="portada-cifra"><strong>{valor}</strong><b>{titulo}</b><small>{detalle}</small></div>'
        for valor, titulo, detalle in cifras
    )
    st.markdown(f'<div class="portada-cifras">{tarjetas}</div>', unsafe_allow_html=True)


def _render_enlaces():
    _cabecera_bloque("Qué puedes consultar", "Cada sección responde a una pregunta. Empieza por el panel general si es tu primera visita.")
    disponibles = _get_sections_for_role(st.session_state.get("user_role", "viewer"))
    with st.container(key="portada-secciones"):
        for i, (seccion, titulo, descripcion, rotulo, icono) in enumerate(_TARJETAS):
            if seccion not in disponibles:
                continue
            with st.container(key=f"portada-card-{i}"):
                st.markdown(
                    f'<div class="portada-enlace"><span class="portada-icono">{_svg(icono)}</span><b>{titulo}</b>'
                    f'<p>{descripcion}</p><small>{rotulo} <span aria-hidden="true">→</span></small></div>',
                    unsafe_allow_html=True,
                )
                if st.button(titulo, key=f"portada-enlace-{i}"):
                    ir_a_seccion(seccion)


def _render_metodo():
    _cabecera_bloque("Cómo trabajamos", "Un proceso en cinco pasos, documentado y revisable.", "portada-metodo")
    pasos = "".join(
        f'<li><span>{i}</span><div><b>{titulo}</b><p>{detalle}</p></div></li>'
        for i, (titulo, detalle) in enumerate(_PASOS, 1)
    )
    principios = "".join(f"<li>{principio}</li>" for principio in _PRINCIPIOS)
    escudo = _svg('<path d="M12 2 4 5v6c0 5 4 8 8 11 4-3 8-6 8-11V5z"/><path d="m9 12 2 2 4-4"/>')
    st.markdown(
        f'<div class="portada-metodo"><ol class="portada-pasos">{pasos}</ol><ul class="portada-principios">{principios}</ul>'
        f'<div class="portada-alcance"><span>{escudo}</span><p><strong>Qué no es ReTo:</strong> no vigila a personas ni genera denuncias automáticas. Trabaja con mensajes públicos y anonimizados, muestra tendencias y no tiene valor probatorio.</p></div></div>',
        unsafe_allow_html=True,
    )
    if st.session_state.pop("_portada_ir_al_metodo", False):
        evento = st.session_state["_portada_metodo"]
        components.html(
            f'<script>/* {evento} */ const ir=()=>window.parent.document.getElementById("portada-metodo")?.scrollIntoView(); requestAnimationFrame(ir); setTimeout(ir,150);</script>',
            height=0,
            width=0,
        )


def _logo(archivo, siglas, alt=""):
    ruta = _reto_asset_file("logos", archivo)
    if ruta is not None:
        return f'<img src="{_logo_data_uri(str(ruta), max_width=180)}" alt="{alt}">'
    return f'<span class="portada-siglas">{siglas}</span>'


def _render_consorcio():
    _cabecera_bloque("Quién está detrás", "Un consorcio de entidades públicas y sociales coordinado por CIFAL Málaga.")
    socios = "".join(
        f'<div class="portada-socio">{_logo(archivo, siglas)}<div><b>{nombre}</b><small>{rol}</small></div></div>'
        for nombre, rol, archivo, siglas in _SOCIOS
    )
    st.markdown(f'<div class="portada-socios">{socios}</div>', unsafe_allow_html=True)
    st.caption("Otros socios: Universidad de Almería, Almería Acoge y Yo Soy El Otro.")


def _render_alcance():
    with st.expander("Alcance y limitaciones de la plataforma"):
        st.markdown(
            "**Alcance.** ReTo analiza mensajes públicos de X sobre la actualidad y comentarios públicos en los canales de YouTube. No se accede a información privada ni a mensajes directos, y las identidades se anonimizan.\n\n"
            "**Metodología.** La IA clasifica el discurso de odio en seis categorías. Personas expertas revisan una muestra. Los resultados describen tendencias en el contenido recogido.\n\n"
            "**Limitaciones.** La clasificación automática puede contener errores y el volumen recogido depende de las cuotas de cada plataforma. "
            "La recogida y el procesamiento de X y YouTube están programados a diario. La disponibilidad de nuevos datos y la revisión de las clasificaciones tienen su propio ritmo. "
            "Los resultados sirven para la investigación y carecen de valor probatorio."
        )
    with st.expander("Actividades del proyecto"):
        st.markdown(
            "- Formación para fuerzas de seguridad, periodistas, entrenadores y voluntariado.\n"
            "- Talleres y encuentros culturales y deportivos para jóvenes y comunidades.\n"
            "- Herramientas de análisis, estudios y materiales audiovisuales abiertos.\n"
            "- Puntos de atención y asistencia jurídica a víctimas."
        )
    st.markdown(
        f'<div class="portada-financiacion">{_logo("07_eu.png", "UE", "Unión Europea")}'
        '<p>Proyecto cofinanciado por la Unión Europea, programa CERV (CERV-2024-CHAR-LITI). Junio de 2025 – mayo de 2027. Andalucía actúa como modelo para su replicación en el resto de España.</p></div>',
        unsafe_allow_html=True,
    )


def render_proyecto():
    variables = f"--portada-ink:{INK};--portada-navy:{NAVY};--portada-muted:{MUTED};--portada-subtle:{SUBTLE}"
    with st.container(key="portada"):
        st.markdown(f"<style>.st-key-portada{{{variables}}}{_CSS}</style>", unsafe_allow_html=True)
        with st.container(key="portada-hero"):
            intro, pulso = st.columns([3, 2], gap="medium")
            with intro:
                _render_intro()
            contexto = get_script_run_ctx()
            # Los loaders son independientes, de solo lectura y comparten la caché del dashboard.
            with ThreadPoolExecutor(
                max_workers=5, initializer=add_script_run_ctx, initargs=(None, contexto)
            ) as pool:
                fuentes = {
                    "semaforo": _semaforo_diario, "semana": _ultima_semana_x,
                    "clasificacion": _ultima_clasificacion_x, "delitos": _delitos_interior,
                    "x": _mensajes_x, "youtube": _comentarios_youtube,
                    "medios": load_medios_con_datos, "validados": _mensajes_validados,
                }
                datos = {clave: pool.submit(_leer, loader) for clave, loader in fuentes.items()}
                clasificacion = datos["clasificacion"].result()
                with pulso:
                    _render_pulso(datos, clasificacion)
                x, youtube, medios, validados = (datos[k].result() for k in ("x", "youtube", "medios", "validados"))
        _render_cifras(x, youtube, medios, validados, clasificacion)
        _render_enlaces()
        _render_metodo()
        _render_consorcio()
        _render_alcance()
