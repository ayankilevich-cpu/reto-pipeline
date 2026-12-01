"""Sección «Delitos de odio (oficial)» del dashboard.

Fuentes:
- Ministerio del Interior (delitos.*_minint): hechos conocidos por las FFCCSS.
- Fiscalía General del Estado (delitos.fact_prosecution_discrimination_motives y
  delitos.fact_fiscalia_investigations_by_legal_article): diligencias, denuncias,
  escritos de acusación y sentencias. Año = año de los datos (cada Memoria anual
  publica los del año anterior). Serie reconstruida el 09/10/2026.

Las dos fuentes miden cosas distintas y nunca se suman.
"""
from __future__ import annotations

import sys
from html import escape
from pathlib import Path
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

from components.chart_style import (
    INK, MUTED, NAVY, SUBTLE, encabezado_grafico, fmt_int, fmt_pct, fmt_proporcion, kpi_tarjetas, nota_fuente,
)
from components.db_helpers import _pooled_conn
from components.ui import _render_section_header
from components.exports import render_descargas_menu


# ── Constantes de la sección ─────────────────────────────────────────────
DELITOS_YEAR_MIN = 2018  # la serie de Interior empieza en 2018; Fiscalía 2017 queda en BD

INTERIOR_MOTIVOS_DESDE = 2018
INTERIOR_SEXO_MOTIVOS_DESDE = 2018
_AZUL_ACERO = "#8AA4BF"

FUENTE_TODAS = "Ambas"
FUENTE_INTERIOR = "Ministerio del Interior"
FUENTE_FISCALIA = "Fiscalía General del Estado"
FUENTES = [FUENTE_TODAS, FUENTE_INTERIOR, FUENTE_FISCALIA]
_FUENTE_KEY = {FUENTE_TODAS: "todas", FUENTE_INTERIOR: "interior", FUENTE_FISCALIA: "fiscalia"}

# Motivo común (filtro único para las dos fuentes)
MOTIVO_COMUN_INTERIOR = {
    "RACISMO_XENOFOBIA": "Racismo / Xenofobia",
    "ANTISEMITISMO": "Antisemitismo",
    "ANTIGITANISMO": "Antigitanismo",
    "ISLAMOFOBIA": "Islamofobia",
    "RELIGION": "Religión / Creencias",
    "IDEOLOGIA": "Ideología",
    "ORI_SEX_IDENT_GEN": "Orientación sexual / Identidad de género",
    "DISCRIM_SEXO_GENERO": "Sexo / Género",
    "APOROFOBIA": "Aporofobia",
    "DISCAPACIDAD": "Discapacidad",
    "DISCRIM_ENFERMEDAD": "Enfermedad",
    "DISCRIM_GENERACIONAL": "Edad / Generacional",
}
MOTIVO_COMUN_FISCALIA = {
    "RACISMO": "Racismo / Xenofobia",
    "ANTISEMITISMO": "Antisemitismo",
    "ANTIGITANISMO": "Antigitanismo",
    "RELIGION": "Religión / Creencias",
    "IDEOLOGIA": "Ideología",
    "ORI_IDENT_GENERO": "Orientación sexual / Identidad de género",
    "GENERO": "Sexo / Género",
    "SEXO": "Sexo / Género",
    "APOROFOBIA": "Aporofobia",
    "DISCAPACIDAD": "Discapacidad",
    "ENFERMEDAD": "Enfermedad",
    "EDAD": "Edad / Generacional",
    "SITUACION_FAMILIAR": "Situación familiar",
    "MULTIPLES": "Motivos múltiples",
}
# Motivos publicados agrupados (Memoria con datos 2022): se muestran si se
# selecciona cualquiera de sus componentes.
GRUPOS_FISCALIA = {
    "GRP_ANTISEMITISMO_ANTIGITANISMO": ("Antisemitismo y antigitanismo (agrupado)", {"Antisemitismo", "Antigitanismo"}),
    "GRP_IDEOLOGIA_RELIGION": ("Ideología, religión y creencias (agrupado)", {"Ideología", "Religión / Creencias"}),
    "GRP_DISCAPACIDAD_ENFERMEDAD": ("Enfermedad y discapacidad (agrupado)", {"Discapacidad", "Enfermedad"}),
}

TIPOS_FISCALIA = {
    "investigation": "Diligencias de investigación",
    "complaint": "Denuncias y querellas",
    "indictment": "Escritos de acusación",
    "sentence": "Sentencias",
}
TIPOS_CORTOS = {
    TIPOS_FISCALIA["investigation"]: "Diligencias",
    TIPOS_FISCALIA["complaint"]: "Denuncias",
    TIPOS_FISCALIA["indictment"]: "Acusaciones",
    TIPOS_FISCALIA["sentence"]: "Sentencias",
}
TIPOS_COLORS = {
    "Diligencias de investigación": NAVY,
    "Denuncias y querellas": "#C2793A",
    "Escritos de acusación": "#4F6D8C",
    "Sentencias": _AZUL_ACERO,
}

AGE_LABELS = {
    "MENORES": "Menores de edad",
    "18_25": "18–25 años",
    "26_40": "26–40 años",
    "41_50": "41–50 años",
    "51_65": "51–65 años",
    "65_MAS": "Más de 65 años",
    "DESCONOCIDA": "Desconocida",
}


def _motivo_interior(code: str) -> str:
    return MOTIVO_COMUN_INTERIOR.get(code, code)


def _age_label(code: str) -> str:
    return AGE_LABELS.get(code, code)


# ── Carga de datos ───────────────────────────────────────────────────────
@st.cache_data(ttl=86400, max_entries=64)
def load_crime_totals() -> pd.DataFrame:
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT year, bias_motive_code, crimes_total
            FROM delitos.fact_crime_totals_minint
            ORDER BY year, bias_motive_code
        """, conn)
    df["motivo"] = df["bias_motive_code"].map(_motivo_interior)
    return df


@st.cache_data(ttl=86400, max_entries=64)
def load_crime_solved() -> pd.DataFrame:
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT year, bias_motive_code, crimes_solved
            FROM delitos.fact_crime_solved_minint
            ORDER BY year, bias_motive_code
        """, conn)
    df["motivo"] = df["bias_motive_code"].map(_motivo_interior)
    return df


@st.cache_data(ttl=86400, max_entries=64)
def load_authors_age() -> pd.DataFrame:
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT year, age_group_code, n_authors
            FROM delitos.fact_authors_by_age_minint
            ORDER BY year, age_group_code
        """, conn)
    df["grupo_edad"] = df["age_group_code"].map(_age_label)
    return df


@st.cache_data(ttl=86400, max_entries=64)
def load_investigations_sex() -> pd.DataFrame:
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT year, bias_code, male, female
            FROM delitos.fact_investigaciones_sexo_minint
            ORDER BY year, bias_code
        """, conn)
    df["motivo"] = df["bias_code"].map(_motivo_interior)
    return df


@st.cache_data(ttl=86400, max_entries=64)
def load_fiscalia_motives() -> pd.DataFrame:
    """Motivos + fila TOTAL oficial por año y tipo (solo filas con dato publicado)."""
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT source_type, year, motive_code, motive_label, value
            FROM delitos.fact_prosecution_discrimination_motives
            WHERE data_available
            ORDER BY year, source_type, motive_code
        """, conn)
    df["tipo"] = df["source_type"].map(TIPOS_FISCALIA)
    return df


@st.cache_data(ttl=86400, max_entries=64)
def load_fiscalia_articles() -> pd.DataFrame:
    """Diligencias / escritos de acusación / sentencias por artículo del Código Penal."""
    with _pooled_conn() as conn:
        df = pd.read_sql("""
            SELECT year, source_type, legal_article, legal_description,
                   investigations AS n
            FROM delitos.fact_fiscalia_investigations_by_legal_article
            WHERE data_available
            ORDER BY year, source_type, legal_article
        """, conn)
    df["tipo"] = df["source_type"].map(TIPOS_FISCALIA)
    return df


def _fiscalia_totales(df_fisc: pd.DataFrame) -> pd.DataFrame:
    """Fila TOTAL oficial por año y tipo (solo años con dato publicado)."""
    return df_fisc[df_fisc["motive_code"] == "TOTAL"][["source_type", "tipo", "year", "value"]]


def _fiscalia_motivos_filtrados(df_fisc: pd.DataFrame, selected_motives: list[str]) -> pd.DataFrame:
    """Motivos de Fiscalía (sin TOTAL ni desglose DET_) mapeados al motivo común."""
    df = df_fisc[(df_fisc["motive_code"] != "TOTAL") & (~df_fisc["motive_code"].str.startswith("DET_"))].copy()
    sel = set(selected_motives)
    df["motivo"] = df["motive_code"].map(MOTIVO_COMUN_FISCALIA)
    for code, (label, componentes) in GRUPOS_FISCALIA.items():
        mask = df["motive_code"] == code
        df.loc[mask, "motivo"] = label if componentes & sel else None
    df = df[df["motivo"].notna()]
    es_grupo = df["motive_code"].str.startswith("GRP_")
    return df[es_grupo | df["motivo"].isin(sel)]


def _variacion(actual, anterior, year):
    if actual is None or anterior is None or not anterior:
        return "", MUTED
    cambio = (actual - anterior) / anterior * 100
    if not cambio:
        return f"Sin variación respecto a {year - 1}", MUTED
    flecha, color = ("▲", "#A32D2D") if cambio > 0 else ("▼", "#2F855A")
    return f"{flecha} {fmt_pct(abs(cambio))} respecto a {year - 1}", color


def _rotulo(texto):
    st.markdown(
        f"<p style='font-size:13px;font-weight:700;color:{NAVY};letter-spacing:0.06em;margin:12px 0 0'>{texto}</p>",
        unsafe_allow_html=True,
    )


def _grafico(fig, titulo, *, mostrar=True):
    fig.update_layout(separators=",.", font_color=INK)
    if mostrar:
        st.plotly_chart(fig, use_container_width=True, theme=None)
    return {"title": titulo, "fig": fig, "kind": "plotly"}


def _barras(pares, titulo):
    """Dibuja barras HTML y devuelve su equivalente para el PDF."""
    pares = [(str(label), int(n)) for label, n in pares]
    maximo = max(n for _, n in pares) or 1
    colores = [NAVY] + [_AZUL_ACERO] * (len(pares) - 1)
    filas = []
    for (nombre, n), color in zip(pares, colores):
        filas.append(
            f"<div style='margin:5px 0;color:{INK};font-size:13px'>{escape(nombre)}"
            f"<div style='display:flex;align-items:center;gap:7px'><div style='height:8px;width:{88 * n / maximo}%;"
            f"background:{color};border-radius:4px'></div><strong>{fmt_int(n)}</strong></div></div>"
        )
    st.markdown("".join(filas), unsafe_allow_html=True)
    fig = go.Figure(go.Bar(
        y=[nombre for nombre, _ in pares], x=[n for _, n in pares], orientation="h",
        marker_color=colores, text=[fmt_int(n) for _, n in pares], textposition="outside",
        cliponaxis=False, hovertemplate="%{y} · %{text}<extra></extra>",
    ))
    fig.update_layout(height=max(220, 30 * len(pares) + 55), margin=dict(t=18, r=38, b=20, l=18),
                      xaxis=dict(visible=False), yaxis=dict(type="category", autorange="reversed", automargin=True))
    return _grafico(fig, titulo, mostrar=False)


def _interior_evolucion(serie):
    inicio, fin = int(serie.index[0]), int(serie.index[-1])
    ultimo = serie.iloc[-1]
    if len(serie) == 1:
        titulo = f"Interior registró {fmt_int(ultimo)} delitos de odio en {fin}"
    elif ultimo == serie.max():
        titulo = f"{fin} marca el máximo de la serie: {fmt_int(ultimo)} delitos de odio conocidos"
    else:
        titulo = f"Los delitos de odio conocidos pasan de {fmt_int(serie.iloc[0])} en {inicio} a {fmt_int(ultimo)} en {fin}"
    with st.container(border=True):
        encabezado_grafico(titulo, "Hechos conocidos por año para los motivos seleccionados.")
        fig = go.Figure(go.Bar(
            x=serie.index.astype(str).tolist(), y=serie.tolist(),
            marker_color=[_AZUL_ACERO] * (len(serie) - 1) + [NAVY],
            text=[fmt_int(v) for v in serie], textposition="outside", cliponaxis=False,
            hovertemplate="%{x} · %{text} delitos<extra></extra>",
        ))
        fig.update_layout(
            height=290, margin=dict(t=16, r=18, b=28, l=20),
            xaxis=dict(type="category"), yaxis=dict(range=[0, max(1, serie.max()) * 1.17], tickformat=",.0f"),
        )
        return _grafico(fig, titulo)


def _motivos_esclarecimiento(motivos):
    cabecera = "Motivos y esclarecimiento"
    if motivos.empty:
        encabezado_grafico(cabecera, "No hay datos por motivo para el último año seleccionado.")
        return None

    nombre, primero = next(iter(motivos.iterrows()))
    cabecera = f"{nombre} concentra {fmt_proporcion(primero['crimes_total']/motivos['crimes_total'].sum()*100)} de los delitos"
    elegibles = motivos.loc[motivos["crimes_total"].ge(50)].dropna(subset=["tasa"])
    if not elegibles.empty:
        cabecera += f"; {elegibles['tasa'].idxmin()} es el motivo que menos se esclarece"
    encabezado_grafico(cabecera, "Hechos conocidos y porcentaje esclarecido en el último año seleccionado.")

    filas = [
        "<tr><th scope='col'>Motivo</th><th scope='col'>Delitos</th>"
        "<th scope='col'>Esclarecidos</th></tr>"
    ]
    fig = go.Figure()
    colores = []
    for i, (label, row) in enumerate(motivos.iterrows()):
        color = NAVY if i == 0 else _AZUL_ACERO
        colores.append(color)
        tasa = row["tasa"]
        porcentaje = "—" if pd.isna(tasa) else fmt_pct(tasa, 0)
        mini = "" if pd.isna(tasa) else (
            f"<span style='display:inline-block;width:40px;background:#CFE3D6;border-radius:3px;margin-right:5px'>"
            f"<span style='display:block;width:{tasa}%;height:6px;background:#2F855A;border-radius:3px'></span></span>"
        )
        filas.append(
            f"<tr><th scope='row' style='font-weight:500;text-align:left'>{escape(label)}"
            f"<div style='width:{100 * row['crimes_total'] / primero['crimes_total']}%;background:{color};height:5px;"
            f"border-radius:3px;margin-top:4px'></div></th>"
            f"<td style='text-align:right'>{fmt_int(row['crimes_total'])}</td>"
            f"<td style='text-align:right;white-space:nowrap'>{mini}{porcentaje}</td></tr>"
        )
    st.markdown("<table style='width:100%;font-size:13px'>" + "".join(filas) + "</table>", unsafe_allow_html=True)
    fig.add_bar(
        x=motivos["crimes_total"].tolist(), y=motivos.index.tolist(), orientation="h", marker_color=colores,
        text=[f"{fmt_int(n)} · {fmt_pct(tasa, 0) if pd.notna(tasa) else '—'} esclarecidos"
              for n, tasa in zip(motivos["crimes_total"], motivos["tasa"])],
        textposition="outside", cliponaxis=False, hovertemplate="%{y} · %{text}<extra></extra>",
    )
    fig.update_layout(height=max(280, len(motivos) * 32 + 50), margin=dict(l=20, r=110, t=18, b=20),
                      yaxis=dict(type="category", autorange="reversed", automargin=True),
                      xaxis=dict(visible=False, range=[0, primero["crimes_total"] * 1.3]))
    return _grafico(fig, cabecera, mostrar=False)


def _edad_autores(edades, edad_desconocida, menores, pct_mujeres):
    if edades.empty or not edades.sum():
        encabezado_grafico("Edad de los autores", "No hay datos de edad para el último año seleccionado.")
        return None
    pct = menores / edades.sum() * 100
    fraccion = fmt_proporcion(pct)
    cantidad = f"El {fraccion}" if fraccion.endswith("%") else fraccion.capitalize()
    titulo = f"{cantidad} de los autores tienen menos de 26 años"
    encabezado_grafico(titulo, "Personas investigadas o detenidas con edad conocida.")
    figura = _barras(edades.items(), titulo)
    if edad_desconocida:
        nota_fuente(f"Hay {fmt_int(edad_desconocida)} personas con edad desconocida.")
    if pct_mujeres is not None:
        nota_fuente(f"En los años seleccionados, el {fmt_pct(pct_mujeres)} de las personas investigadas o detenidas con sexo conocido son mujeres.")
    return figura


def _detalle_sexo(sexo):
    with st.expander("Ver detalle por sexo y motivo"):
        if sexo.empty:
            st.info("No hay datos por sexo y motivo para esta selección.")
            return None
        resumen = sexo.groupby("motivo")[["male", "female"]].sum().sort_values("male", ascending=False)
        conocidos = resumen["male"] + resumen["female"]
        resumen["% Mujeres"] = (100 * resumen["female"] / conocidos.where(conocidos.gt(0))).map(
            lambda x: fmt_pct(x) if pd.notna(x) else "—"
        )
        fig = go.Figure()
        for campo, nombre, color in (("male", "Hombres", NAVY), ("female", "Mujeres", _AZUL_ACERO)):
            fig.add_bar(x=resumen[campo].tolist(), y=resumen.index.tolist(), name=nombre, orientation="h",
                        marker_color=color, text=[fmt_int(n) for n in resumen[campo]],
                        hovertemplate="%{y} · %{fullData.name}: %{text}<extra></extra>")
        fig.update_layout(barmode="stack", height=max(280, 27 * len(resumen) + 75),
                          yaxis=dict(type="category", autorange="reversed"),
                          xaxis=dict(tickformat=",.0f"), legend=dict(orientation="h", y=1.03),
                          margin=dict(t=44, b=20, l=18, r=18))
        salida = _grafico(fig, "Investigados o detenidos por sexo y motivo")
        tabla = resumen.rename(columns={"male": "Hombres", "female": "Mujeres"}).rename_axis("Motivo")
        st.dataframe(tabla.assign(Hombres=tabla["Hombres"].map(fmt_int), Mujeres=tabla["Mujeres"].map(fmt_int)))
        return salida


def _render_interior(totales, esclarecidos, edades, sexo, anios, motivos):
    _rotulo("MINISTERIO DEL INTERIOR · HECHOS CONOCIDOS")
    totales = totales.loc[totales["year"].ge(INTERIOR_MOTIVOS_DESDE)]
    anios_interior = sorted(set(totales["year"]) & set(anios))
    if not anios_interior:
        st.info("El Ministerio del Interior no tiene datos para los años seleccionados.")
        return pd.DataFrame(), []

    year = anios_interior[-1]
    totales = totales.loc[totales["motivo"].isin(motivos)]
    esclarecidos = esclarecidos.loc[esclarecidos["motivo"].isin(motivos)]
    seleccion = totales.loc[totales["year"].isin(anios)]
    conteos = totales.groupby("year")["crimes_total"].sum()
    resueltos = esclarecidos.groupby("year")["crimes_solved"].sum()
    conteos_sel = conteos[conteos.index.isin(anios)]
    total = conteos.get(year)
    n_resueltos = resueltos.get(year)
    texto_var, color_var = _variacion(total, conteos.get(year - 1), year)
    por_motivo = (
        seleccion.loc[seleccion["year"].eq(year)].groupby("motivo")["crimes_total"].sum().to_frame()
        .join(esclarecidos.loc[esclarecidos["year"].eq(year)].groupby("motivo")["crimes_solved"].sum())
        .sort_values("crimes_total", ascending=False)
    )
    por_motivo = por_motivo[por_motivo["crimes_total"].gt(0)]
    por_motivo["tasa"] = 100 * por_motivo["crimes_solved"] / por_motivo["crimes_total"]
    top = por_motivo["crimes_total"].head(1)
    texto_top = f"{fmt_int(top.iloc[0])} delitos, el {fmt_pct(100 * top.iloc[0] / total)}" if not top.empty and total else ""

    edad_year = edades.loc[edades["year"].eq(year)]
    edad_desconocida = edad_year.loc[edad_year["age_group_code"].eq("DESCONOCIDA"), "n_authors"].sum()
    edad_conocida = edad_year.loc[edad_year["age_group_code"].ne("DESCONOCIDA")]
    menores = edad_conocida.loc[edad_conocida["age_group_code"].isin(["MENORES", "18_25"]), "n_authors"].sum()
    edades_agg = edad_conocida.groupby("grupo_edad")["n_authors"].sum().sort_values(ascending=False)
    autores = edades_agg.sum()
    kpi_tarjetas([
        (f"Delitos de odio en {year}", fmt_int(total), texto_var),
        (f"Esclarecidos en {year}", fmt_pct(100 * n_resueltos / total) if total and n_resueltos is not None else "—", "de los hechos conocidos"),
        ("Motivo principal", str(top.index[0]) if not top.empty else "—", texto_top),
        ("Autores menores de 26 años", fmt_pct(100 * menores / autores) if autores else "—",
         f"{fmt_int(menores)} de {fmt_int(autores)} en {year}" if autores else ""),
    ], color_detalle=MUTED, detail_colors=[color_var], wrap_values=True)

    figuras = []
    if not conteos_sel.empty:
        figuras.append(_interior_evolucion(conteos_sel))
    if "Islamofobia" in seleccion["motivo"].values:
        nota_fuente("El informe de 2025 publica la Islamofobia por separado y ofrece el dato retrospectivo de 2024.")

    sexo_anios = sexo.loc[sexo["year"].isin(anios) & sexo["year"].ge(INTERIOR_SEXO_MOTIVOS_DESDE)]
    por_sexo = sexo_anios[["male", "female"]].sum()
    conocidos = por_sexo.sum()
    pct_mujeres = 100 * por_sexo["female"] / conocidos if conocidos else None
    izq, der = st.columns(2)
    with izq, st.container(border=True):
        figura = _motivos_esclarecimiento(por_motivo)
        if figura:
            figuras.append(figura)
    with der, st.container(border=True):
        figura = _edad_autores(edades_agg, edad_desconocida, menores, pct_mujeres)
        if figura:
            figuras.append(figura)
    fig_sexo = _detalle_sexo(sexo_anios.loc[sexo_anios["motivo"].isin(motivos)])
    if fig_sexo:
        figuras.append(fig_sexo)

    tabla = seleccion.pivot_table(index="motivo", columns="year", values="crimes_total", aggfunc="sum")
    tabla["Total"] = tabla.sum(axis=1)
    return tabla.astype("Int64").sort_values("Total", ascending=False).rename_axis("Motivo"), figuras


def _unir_con_ni(textos):
    return f"{', '.join(textos[:-1])} ni {textos[-1]}" if len(textos) > 1 else textos[0]


def _nota_totales_fiscalia(omisiones, datos, anios_sin_denuncias):
    nota = f"La Fiscalía no publicó el total de {', ni el de '.join(omisiones)}."
    desglose = datos.loc[
        datos["source_type"].eq("complaint") & datos["year"].isin(anios_sin_denuncias)
        & datos["motive_code"].ne("TOTAL") & ~datos["motive_code"].str.startswith("DET_")
    ]
    sumas = desglose.groupby("year")["value"].sum(min_count=1).dropna().to_dict()
    # Memoria de la Fiscalía de 2024 (datos de 2023): suma del desglose de denuncias y querellas.
    denuncias_por_motivo_2023 = 236
    if 2023 in anios_sin_denuncias:
        sumas.setdefault(2023, denuncias_por_motivo_2023)
    for anio, suma in sorted(sumas.items()):
        nota += (
            f" En {anio} las denuncias solo aparecen desglosadas por motivo (suman {fmt_int(suma)}, "
            "pero un procedimiento puede tener varios motivos), por lo que no se usan como total."
        )
    nota_fuente(nota)


def _fiscalia_evolucion(totales, datos, anios):
    publicados = totales.pivot(index="year", columns="source_type", values="value").reindex(columns=TIPOS_FISCALIA)
    seleccion = publicados.reindex(anios)
    serie = seleccion["investigation"].dropna()
    titulo = "Evolución de la actividad del Ministerio Fiscal"
    if not serie.empty:
        year, ultimo = int(serie.index[-1]), int(serie.iloc[-1])
        recientes = serie.loc[serie.index >= year - 3]
        minimo = recientes.min()
        desde = int(recientes.idxmin())
        if desde < year and minimo > 0:
            salto = ultimo / minimo
            if salto >= 3:
                cambio = "se triplican" if salto < 3.5 else f"se multiplican por {salto:.1f}".replace(".", ",")
                titulo = f"Las diligencias de investigación {cambio} desde {desde} (de {fmt_int(minimo)} a {fmt_int(ultimo)})"
            else:
                titulo = f"Las diligencias de investigación pasan de {fmt_int(minimo)} en {desde} a {fmt_int(ultimo)} en {year}"
        else:
            titulo = f"La Fiscalía registra {fmt_int(ultimo)} diligencias de investigación en {year}"

    encabezado_grafico(titulo, "Actuaciones del Ministerio Fiscal por año.")
    fig = go.Figure()
    maximo = 0
    huecos_por_anio = {}
    omisiones = []
    for code, nombre in TIPOS_FISCALIA.items():
        publicados_serie = publicados[code].dropna()
        primer_anio = publicados_serie.first_valid_index()
        valores = [None if pd.isna(x) else int(x) for x in seleccion[code]]
        faltantes = [anio for anio, valor in zip(anios, valores) if valor is None]
        huecos = [anio for anio in faltantes if primer_anio is None or anio >= primer_anio]
        periodos = [f"antes de {primer_anio}"] if len(huecos) < len(faltantes) else []
        periodos.extend(f"en {anio}" for anio in huecos)
        if periodos:
            omisiones.append(f"{nombre.lower()} {_unir_con_ni(periodos)}")
        for anio in huecos:
            huecos_por_anio.setdefault(anio, []).append(TIPOS_CORTOS[nombre].lower())

        maximo = max(maximo, max((v for v in valores if v is not None), default=0))
        texto = [fmt_int(x) if x is not None else "" for x in valores]
        aislados = [
            valor is not None and anio - 1 not in publicados_serie.index and anio + 1 not in publicados_serie.index
            for anio, valor in zip(anios, valores)
        ]
        color = TIPOS_COLORS[nombre]
        fig.add_scatter(
            x=anios, y=valores, mode="lines+markers+text", name=nombre, connectgaps=False,
            line=dict(color=color), marker=dict(size=[7 if aislado else 6 for aislado in aislados]),
            text=[etiqueta if aislado else "" for etiqueta, aislado in zip(texto, aislados)],
            textposition="top center", textfont=dict(size=12, color=color), customdata=texto,
            hovertemplate="%{x} · %{fullData.name}: %{customdata}<extra></extra>",
        )
        if valores[-1] is not None and not aislados[-1]:
            fig.add_annotation(x=anios[-1], y=valores[-1], text=texto[-1], showarrow=False,
                               xanchor="left", xshift=6, font=dict(size=12, color=color))
    for anio, actuaciones in sorted(huecos_por_anio.items()):
        fig.add_shape(type="rect", xref="x", x0=anio - 0.5, x1=anio + 0.5,
                      yref="paper", y0=0, y1=1, fillcolor="#EEF1F5", line_width=0, layer="below")
        fig.add_annotation(x=anio, xref="x", y=1, yref="paper", yanchor="bottom", showarrow=False,
                           text=f"Sin total de {_unir_con_ni(actuaciones)}", font=dict(size=11, color=SUBTLE))
    fig.update_layout(
        height=320, margin=dict(t=65, r=45, b=25, l=25),
        xaxis=dict(dtick=1, range=[anios[0] - 0.5, anios[-1] + 0.5]),
        yaxis=dict(tickformat=",.0f", range=[0, max(maximo * 1.10, 1)]),
        legend=dict(orientation="h", x=0, y=1.12, yanchor="bottom"),
    )
    figura = _grafico(fig, titulo)
    if omisiones:
        _nota_totales_fiscalia(omisiones, datos, seleccion.index[seleccion["complaint"].isna()])
    return figura


_ARTICULOS_CORTOS = {
    "510.1": "Incitación al odio",
    "510.2": "Lesión de la dignidad / enaltecimiento",
    "22.4": "Agravante de discriminación",
    "511-512": "Denegación de prestaciones",
    "173.1": "Integridad moral",
    "170.1": "Amenazas a colectivos",
    "522-525": "Libertad religiosa",
    "314": "Discriminación laboral",
    "515.4": "Asociación ilícita",
    "174": "Tortura",
}


def _fiscalia_articulos(articulos):
    opciones = [TIPOS_FISCALIA[c] for c in ("investigation", "indictment", "sentence") if TIPOS_FISCALIA[c] in articulos["tipo"].values]
    if not opciones:
        encabezado_grafico("Artículos del Código Penal", "No hay datos por artículo para los años seleccionados.")
        return None
    tipo = opciones[0]
    if len(opciones) > 1:
        tipo = st.segmented_control("Tipo de actuación", opciones, default=tipo, key="delitos_fisc_tipo_art",
                                   format_func=TIPOS_CORTOS.__getitem__) or tipo
    serie = articulos.loc[articulos["tipo"].eq(tipo)].groupby("legal_article")["n"].sum().sort_values(ascending=False)
    pct_510 = serie.reindex(["510.1", "510.2"], fill_value=0).sum() / serie.sum() * 100 if serie.sum() else 0
    titulo = f"El artículo 510 del Código Penal concentra el {fmt_pct(pct_510, 0)} de las actuaciones"
    encabezado_grafico(titulo, "Actuaciones por artículo en los años seleccionados.")
    pares = [
        ("Otros artículos" if codigo == "OTROS" else f"{codigo} · {_ARTICULOS_CORTOS.get(codigo, 'Otros supuestos')}", n)
        for codigo, n in serie.items()
    ]
    figura = _barras(pares, titulo)
    if tipo == TIPOS_FISCALIA["sentence"]:
        nota_fuente("En sentencias, una resolución puede apreciar varios delitos. La suma por artículo puede superar el número de sentencias.")
    return figura


def _barras_motivos_fiscalia(datos, columna, titulo):
    resumen = datos.groupby([columna, "tipo"], as_index=False)["value"].sum()
    fig = px.bar(
        resumen, x="value", y=columna, color="tipo", orientation="h", barmode="group",
        color_discrete_map=TIPOS_COLORS,
        labels={"value": "Actuaciones", columna: "Motivo", "tipo": "Actuación"},
    )
    fig.update_traces(hovertemplate="%{y} · %{fullData.name}: %{x:,.0f}<extra></extra>")
    fig.update_layout(height=max(340, 29 * resumen[columna].nunique() + 90), margin=dict(t=65, b=25, r=25),
                      xaxis=dict(tickformat=",.0f"), yaxis=dict(type="category", categoryorder="total ascending"),
                      legend=dict(orientation="h", y=1.02))
    return _grafico(fig, titulo)


def _fiscalia_desglose(motivos, religion, anios):
    with st.expander("Ver motivos de discriminación (Fiscalía)"):
        if motivos.empty:
            st.info("La Fiscalía publica motivos desde los datos de 2022. No hay datos de motivos para esta selección.")
            return []
        figuras = [_barras_motivos_fiscalia(motivos, "motivo", "Fiscalía · Motivos de discriminación")]
        notas = ["Un mismo procedimiento puede tener varios motivos. La suma por motivo puede superar el total."]
        if 2022 in motivos["year"].values:
            notas.append("En 2022 la Fiscalía publicó algunos motivos agrupados.")
        anteriores = [str(y) for y in anios if y < 2022]
        if anteriores:
            notas.append(f"Sin desglose por motivo en {', '.join(anteriores)}.")
        nota_fuente(" ".join(notas))
        if not religion.empty:
            encabezado_grafico("Detalle de Religión / Creencias", "Desglose publicado desde 2025.")
            figuras.append(_barras_motivos_fiscalia(religion, "motive_label", "Fiscalía · Detalle de Religión / Creencias"))
        return figuras


def _render_fiscalia(totales, datos, articulos, anios, motivos):
    _rotulo("FISCALÍA GENERAL DEL ESTADO · ACTIVIDAD DEL MINISTERIO FISCAL")
    anios_fiscales = sorted(set(totales["year"]) & set(anios))
    if not anios_fiscales:
        st.info("La Fiscalía no tiene datos para los años seleccionados.")
        return pd.DataFrame(), []

    year = anios_fiscales[-1]
    tarjetas, colores = [], []
    for code, nombre in TIPOS_FISCALIA.items():
        serie = totales.loc[totales["source_type"].eq(code)].set_index("year")["value"]
        actual = serie.get(year)
        variacion, color = _variacion(actual, serie.get(year - 1), year)
        tarjetas.append((f"{nombre} en {year}", fmt_int(actual), variacion or ("Sin dato publicado" if actual is None else "")))
        colores.append(color)
    kpi_tarjetas(tarjetas, color_detalle=MUTED, detail_colors=colores)
    nota_fuente("Las tarjetas de la Fiscalía usan los totales oficiales y no dependen del filtro de motivos.")

    izq, der = st.columns(2)
    with izq, st.container(border=True):
        figuras = [_fiscalia_evolucion(totales, datos, anios)]
    with der, st.container(border=True):
        figura = _fiscalia_articulos(articulos.loc[articulos["year"].isin(anios)])
        if figura:
            figuras.append(figura)

    datos = datos.loc[datos["year"].isin(anios)]
    motivos_fisc = _fiscalia_motivos_filtrados(datos, motivos)
    religion = datos.loc[datos["motive_code"].str.startswith("DET_")] if "Religión / Creencias" in motivos else datos.iloc[:0]
    figuras.extend(_fiscalia_desglose(motivos_fisc, religion, anios))
    tabla = motivos_fisc.pivot_table(index=["tipo", "motivo"], columns="year", values="value", aggfunc="sum")
    tabla = tabla.rename_axis(index=["Actuación", "Motivo"])
    if not tabla.empty:
        tabla["Total"] = tabla.sum(axis=1)
    return tabla.astype("Int64"), figuras


def _tabla_es(tabla):
    return tabla.apply(lambda col: col.map(lambda valor: fmt_int(valor) if pd.notna(valor) else "—"))


def render_delitos():
    """Presenta las dos series oficiales y mantiene sus recuentos separados."""
    totales = load_crime_totals()
    esclarecidos = load_crime_solved()
    edades = load_authors_age()
    sexo = load_investigations_sex()
    fiscalia = load_fiscalia_motives()
    articulos = load_fiscalia_articles()
    totales_fisc = _fiscalia_totales(fiscalia)
    titulo = "Delitos de odio: datos oficiales"

    principal, descargas = st.columns([6, 1])
    with principal:
        _render_section_header(titulo, "Series publicadas por el Ministerio del Interior y la Fiscalía General del Estado para toda España.")
    st.markdown(
        f"<p style='font-size:14px;color:{MUTED};background:#F6F8FB;border:1px solid #E3E8EF;border-radius:10px;padding:10px 14px'>"
        "Las dos fuentes miden cosas distintas y no se suman: Interior cuenta los hechos conocidos por las fuerzas de seguridad; "
        "la Fiscalía, su actividad judicial (diligencias, denuncias, acusaciones y sentencias).</p>",
        unsafe_allow_html=True,
    )
    filtro_fuente, filtro_anios, filtro_motivos = st.columns([4, 2, 2])
    with filtro_fuente:
        fuente = st.segmented_control("Fuente", FUENTES, default=FUENTE_TODAS, key="delitos_fuente") or FUENTE_TODAS
    interior = fuente != FUENTE_FISCALIA
    fiscal = fuente != FUENTE_INTERIOR
    fk = _FUENTE_KEY[fuente]
    disponibles = set()
    motivos = set()
    if interior:
        disponibles.update(totales["year"])
        motivos.update(totales["motivo"])
    if fiscal:
        disponibles.update(totales_fisc["year"])
        motivos.update(MOTIVO_COMUN_FISCALIA.values())
    anios = sorted(int(year) for year in disponibles if year >= DELITOS_YEAR_MIN)
    motivos = sorted(motivos)
    if not anios:
        st.info("No hay datos publicados para esta fuente.")
        return

    with filtro_anios:
        if len(anios) > 1:
            desde, hasta = st.select_slider("Años", anios, value=(anios[0], anios[-1]), key=f"delitos_rango_{fk}")
        else:
            desde = hasta = anios[0]
            st.caption(f"Años: {desde}")
    seleccion_anios = list(range(desde, hasta + 1))
    with filtro_motivos:
        key = f"delitos_motives_{fk}"
        seleccion = st.session_state.get(key, motivos)
        resumen = "todos" if set(seleccion) == set(motivos) else f"{len(seleccion)} {'motivo' if len(seleccion) == 1 else 'motivos'}"
        with st.popover(f"Motivos: {resumen}"):
            seleccion_motivos = st.multiselect("Motivos", motivos, default=motivos, key=key, label_visibility="collapsed")
    if not seleccion_motivos:
        st.warning("Selecciona al menos un motivo.")
        return

    tablas, figuras = [], []
    if interior:
        tabla, figs = _render_interior(totales, esclarecidos, edades, sexo, seleccion_anios, seleccion_motivos)
        tablas.append(("Interior", tabla))
        figuras.extend(figs)
    if fiscal:
        tabla, figs = _render_fiscalia(totales_fisc, fiscalia, articulos, seleccion_anios, seleccion_motivos)
        tablas.append(("Fiscalía", tabla))
        figuras.extend(figs)
    with st.expander("Ver las tablas por año y motivo"):
        for fuente_tabla, tabla in tablas:
            encabezado_grafico(fuente_tabla)
            if tabla.empty:
                st.info("No hay datos por motivo para esta selección.")
            else:
                st.dataframe(_tabla_es(tabla))
    csv = [(f"{nombre.lower().replace('í', 'i')}_por_año_y_motivo", tabla.reset_index())
           for nombre, tabla in tablas if not tabla.empty]
    with descargas:
        render_descargas_menu("delitos", titulo, csv, figuras, bajo_demanda=True)
    nota_fuente(
        "Fuentes: Ministerio del Interior, Informes sobre la evolución de los delitos de odio en España (2018–2025); "
        "Fiscalía General del Estado, Memorias anuales (datos 2018–2025)."
    )
