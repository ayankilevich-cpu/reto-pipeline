"""Sección "Dataset Gold" del dashboard RETO."""
import sys
from html import escape
from pathlib import Path

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from components.constants import CATEGORIAS_LABELS
from components.ui import _render_section_header, _is_viewer
from components.exports import render_descargas_menu
from components.aviso_criterio import render_aviso_cambio_criterio
from components.chart_style import (
    INK, INT_COLOR, INT_LABEL, MUTED, NAVY,
    encabezado_grafico, fmt_int, fmt_pct, fmt_proporcion, kpi_tarjetas, nota_fuente,
)
from components.db_helpers import load_gold_full
from components.anonimizacion import tabla_publica


def _grafico_tecnico(fig, ejes=("x",)):
    for eje in ejes:
        fig.update_layout({f"{eje}axis_type": "category"})
    fig.update_layout(separators=",.", font_color=INK)
    st.plotly_chart(fig, use_container_width=True, theme=None)


def render_gold_dataset():
    """Sección de análisis del dataset gold (LLM + validación humana)."""
    df = tabla_publica(load_gold_full())

    if df.empty:
        st.warning("No hay datos en el gold dataset.")
        return

    total_samples = len(df)
    plat_counts = df["platform_label"].value_counts().to_dict()
    plat_summary = ", ".join(f"{fmt_int(v)} de {k}" for k, v in plat_counts.items())
    st.caption(f"{fmt_int(total_samples)} mensajes validados manualmente por anotadores humanos ({plat_summary})")

    # ── Filtros ──
    encabezado_grafico("Filtros")
    role = st.session_state.get("user_role", "admin")
    platforms = sorted(df["platform_label"].dropna().unique())
    splits = sorted(df["split"].dropna().unique())
    annotators = sorted(df["annotator_id"].dropna().unique())
    labels = sorted(df["y_odio_final"].dropna().unique())

    if role == "admin":
        col_f0, col_f1, col_f2, col_f3 = st.columns(4)
        with col_f0:
            sel_platforms = st.multiselect("Plataforma", platforms, default=platforms, key="gold_plat", placeholder="Todas las plataformas")
        with col_f1:
            sel_splits = st.multiselect("Partición", splits, default=splits, key="gold_split", placeholder="Seleccionar…")
        with col_f2:
            sel_annotators = st.multiselect("Anotador", annotators, default=annotators, key="gold_annot", placeholder="Seleccionar…")
        with col_f3:
            sel_labels = st.multiselect("Etiqueta final", labels, default=labels, key="gold_label", placeholder="Seleccionar…")
    elif role == "editor":
        col_f0, col_f1, col_f2 = st.columns(3)
        with col_f0:
            sel_platforms = st.multiselect("Plataforma", platforms, default=platforms, key="gold_plat", placeholder="Todas las plataformas")
        with col_f1:
            sel_annotators = st.multiselect("Anotador", annotators, default=annotators, key="gold_annot", placeholder="Seleccionar…")
        with col_f2:
            sel_labels = st.multiselect("Etiqueta final", labels, default=labels, key="gold_label", placeholder="Seleccionar…")
        sel_splits = splits
    else:
        col_f0, col_f1 = st.columns(2)
        with col_f0:
            sel_platforms = st.multiselect("Plataforma", platforms, default=platforms, key="gold_plat", placeholder="Todas las plataformas")
        with col_f1:
            sel_labels = st.multiselect("Etiqueta final", labels, default=labels, key="gold_label", placeholder="Seleccionar…")
        sel_splits = splits
        sel_annotators = annotators

    if not sel_splits or not sel_annotators or not sel_labels or not sel_platforms:
        st.warning("Selecciona al menos un valor en cada filtro.")
        return

    df_f = df[
        df["platform_label"].isin(sel_platforms)
        & df["split"].isin(sel_splits)
        & df["annotator_id"].isin(sel_annotators)
        & df["y_odio_final"].isin(sel_labels)
    ]

    # ── 1. KPIs ──
    encabezado_grafico("Indicadores clave")

    total = len(df_f)
    n_odio = (df_f["y_odio_bin"] == 1).sum()
    concordancia = df_f["coincide_con_llm"].mean() * 100 if df_f["coincide_con_llm"].notna().any() else 0
    pct_corr_odio = pd.to_numeric(df_f["corrigio_odio"], errors="coerce").mean() * 100
    pct_corr_cat = pd.to_numeric(df_f["corrigio_categoria"], errors="coerce").mean() * 100

    kpi_tarjetas([
        ("Mensajes en la selección", fmt_int(total), None),
        ("Odio", fmt_int(n_odio), fmt_pct(n_odio / total * 100) if total else None),
        ("Concordancia con la IA", fmt_pct(concordancia), None),
        ("Corrección de odio", fmt_pct(pct_corr_odio) if pd.notna(pct_corr_odio) else "—", None),
        ("Corrección de categoría", fmt_pct(pct_corr_cat) if pd.notna(pct_corr_cat) else "—", None),
    ], value_colors=[NAVY, "#A32D2D"], color_detalle=MUTED)

    # ── 1b. Comparativa por plataforma ──
    if len(sel_platforms) > 1:
        plat_summary_df = (
            df_f.groupby("platform_label")
            .agg(
                total=("message_uuid", "count"),
                odio=("y_odio_bin", "sum"),
                corr_odio=("corrigio_odio", "mean"),
            )
            .reset_index()
        )
        plat_summary_df["% Odio"] = (pd.to_numeric(plat_summary_df["odio"], errors="coerce").fillna(0) / plat_summary_df["total"] * 100).round(1)
        plat_summary_df["% Corrección"] = (pd.to_numeric(plat_summary_df["corr_odio"], errors="coerce").fillna(0) * 100).round(1)

        col_p1, col_p2 = st.columns(2)
        with col_p1:
            fig_plat = px.bar(
                plat_summary_df, x="platform_label", y="total",
                color="platform_label",
                color_discrete_map={
                    "X": NAVY,
                    "YouTube": "#8AA4BF",
                },
                title="Muestras por plataforma",
                text="total",
            )
            fig_plat.update_layout(height=300, showlegend=False, xaxis_title="")
            fig_plat.update_traces(texttemplate="%{y:,.0f}", textposition="outside")
            _grafico_tecnico(fig_plat)

        with col_p2:
            fig_plat_odio = px.bar(
                plat_summary_df, x="platform_label", y="% Odio",
                color="platform_label",
                color_discrete_map={
                    "X": NAVY,
                    "YouTube": "#8AA4BF",
                },
                title="% Odio por plataforma",
                text="% Odio",
            )
            fig_plat_odio.update_layout(height=300, showlegend=False, xaxis_title="")
            fig_plat_odio.update_traces(texttemplate="%{y:.1f} %", textposition="outside")
            _grafico_tecnico(fig_plat_odio)

    # ── 2. Distribución del etiqueta final ──
    encabezado_grafico("Distribución de la etiqueta final")

    col_pie1, col_pie2 = st.columns(2)

    with col_pie1:
        odio_counts = df_f["y_odio_final"].value_counts().reset_index()
        odio_counts.columns = ["Label", "Cantidad"]
        fig_odio = px.pie(
            odio_counts, names="Label", values="Cantidad",
            color="Label",
            color_discrete_map={"Odio": "#A32D2D", "No Odio": "#D5DEE8", "Dudoso": "#E8C27A"},
            title="Distribución de Odio / No Odio / Dudosos",
        )
        fig_odio.update_layout(height=350)
        _grafico_tecnico(fig_odio, ejes=())

    with col_pie2:
        cat_counts = df_f["y_categoria_final"].dropna().value_counts().reset_index()
        cat_counts.columns = ["Categoría", "Cantidad"]
        cat_counts["Categoría"] = cat_counts["Categoría"].map(
            lambda x: CATEGORIAS_LABELS.get(x, x)
        )
        cat_counts = cat_counts.sort_values("Cantidad", ascending=True)
        fig_cat = px.bar(
            cat_counts, x="Cantidad", y="Categoría", orientation="h",
            color_discrete_sequence=[NAVY],
            labels={"Cantidad": "Mensajes", "Categoría": ""},
            title="Categorías de odio (etiqueta final)",
            text_auto=True,
        )
        fig_cat.update_layout(
            showlegend=False, height=400, yaxis=dict(autorange="reversed", type="category"),
        )
        fig_cat.update_traces(text=[fmt_int(n) for n in cat_counts["Cantidad"]], texttemplate="%{text}", textposition="outside", cliponaxis=False)
        _grafico_tecnico(fig_cat, ejes=("y",))

    # ── 3. Distribución de intensidad ──
    encabezado_grafico("Distribución de intensidad (solo casos de odio)")

    df_odio = df_f[df_f["y_odio_bin"] == 1].copy()

    if not df_odio.empty:
        col_int1, col_int2 = st.columns(2)

        with col_int1:
            int_counts = df_odio["y_intensidad_final"].dropna().value_counts().sort_index().reset_index()
            int_counts.columns = ["Intensidad", "Cantidad"]
            int_counts["Intensidad"] = int_counts["Intensidad"].astype(int).map(
                {1: "1 — Leve", 2: "2 — Ofensivo", 3: "3 — Hostil"}
            )
            fig_int = px.bar(
                int_counts, x="Intensidad", y="Cantidad",
                color="Intensidad",
                color_discrete_map={
                    "1 — Leve": INT_COLOR["1"],
                    "2 — Ofensivo": INT_COLOR["2"],
                    "3 — Hostil": INT_COLOR["3"],
                },
                title="Intensidad del odio",
            )
            fig_int.update_layout(height=350, showlegend=False)
            _grafico_tecnico(fig_int)

        with col_int2:
            # Intensidad por categoría
            int_cat = (
                df_odio.dropna(subset=["y_categoria_final", "y_intensidad_final"])
                .groupby(["y_categoria_final", "y_intensidad_final"])
                .size()
                .reset_index(name="Cantidad")
            )
            int_cat["Categoría"] = int_cat["y_categoria_final"].map(
                lambda x: CATEGORIAS_LABELS.get(x, x)
            )
            int_cat["Intensidad"] = int_cat["y_intensidad_final"].astype(int).map(
                {1: "1 — Leve", 2: "2 — Ofensivo", 3: "3 — Hostil"}
            )
            fig_int_cat = px.bar(
                int_cat, x="Categoría", y="Cantidad", color="Intensidad",
                barmode="stack",
                color_discrete_map={
                    "1 — Leve": INT_COLOR["1"],
                    "2 — Ofensivo": INT_COLOR["2"],
                    "3 — Hostil": INT_COLOR["3"],
                },
                title="Intensidad por categoría",
            )
            fig_int_cat.update_layout(height=350, xaxis_tickangle=-30)
            _grafico_tecnico(fig_int_cat)

        df_cat_int = df_odio.dropna(
            subset=["y_categoria_final", "y_intensidad_final"]
        ).copy()
        if not df_cat_int.empty:
            df_cat_int["y_intensidad_final"] = df_cat_int["y_intensidad_final"].astype(float)
            df_cat_int["categoria_label"] = df_cat_int["y_categoria_final"].map(
                CATEGORIAS_LABELS
            ).fillna(df_cat_int["y_categoria_final"])
            avg_int_gold = (
                df_cat_int.groupby("categoria_label")["y_intensidad_final"]
                .mean().round(2).sort_values(ascending=False)
                .reset_index()
            )
            avg_int_gold.columns = ["Categoría", "Intensidad promedio"]
            fig_avg_gold = px.bar(
                avg_int_gold, x="Intensidad promedio", y="Categoría", orientation="h",
                color_discrete_sequence=[NAVY],
                title="Intensidad promedio por categoría de odio",
                text_auto=".2f",
            )
            fig_avg_gold.update_layout(
                height=380, yaxis=dict(autorange="reversed", type="category"),
            )
            fig_avg_gold.update_traces(texttemplate="%{x:.2f}", textposition="outside", cliponaxis=False)
            _grafico_tecnico(fig_avg_gold, ejes=("y",))
    else:
        st.info("No hay casos de odio en la selección actual.")

    # ── 4. Concordancia LLM vs Humano ──
    encabezado_grafico("Concordancia entre la IA y la validación humana")
    render_aviso_cambio_criterio()

    col_c1, col_c2 = st.columns(2)

    with col_c1:
        # Tasa de corrección por tipo
        correction_data = pd.DataFrame({
            "Aspecto": ["Clasificación (odio/no)", "Categoría", "Intensidad"],
            "% Corregido": [
                pd.to_numeric(df_f["corrigio_odio"], errors="coerce").mean() * 100,
                pd.to_numeric(df_f["corrigio_categoria"], errors="coerce").mean() * 100,
                pd.to_numeric(df_f["corrigio_intensidad"], errors="coerce").mean() * 100,
            ],
        })
        correction_data["% Coincide"] = 100 - correction_data["% Corregido"]

        fig_corr = go.Figure()
        fig_corr.add_trace(go.Bar(
            x=correction_data["Aspecto"], y=correction_data["% Coincide"],
            name="Coincide", marker_color="#8AA4BF",
        ))
        fig_corr.add_trace(go.Bar(
            x=correction_data["Aspecto"], y=correction_data["% Corregido"],
            name="Corregido", marker_color=NAVY,
        ))
        fig_corr.update_layout(
            barmode="stack", title="Tasa de corrección humana",
            yaxis_title="%", height=380,
            legend=dict(orientation="h", yanchor="bottom", y=-0.25),
        )
        _grafico_tecnico(fig_corr)

    with col_c2:
        # Matriz de confusión: LLM vs Humano (clasificación principal)
        df_conf = df_f.dropna(subset=["llm_clasif", "y_odio_final"]).copy()
        if not df_conf.empty:
            # Normalizar LLM labels para comparar
            llm_map = {"ODIO": "Odio", "NO_ODIO": "No Odio", "DUDOSO": "Dudoso"}
            df_conf["llm_label"] = df_conf["llm_clasif"].map(llm_map).fillna(df_conf["llm_clasif"])

            labels_order = ["Odio", "No Odio", "Dudoso"]
            ct = pd.crosstab(
                df_conf["llm_label"], df_conf["y_odio_final"],
                rownames=["LLM"], colnames=["Humano"],
            ).reindex(index=labels_order, columns=labels_order, fill_value=0)

            fig_cm = go.Figure(data=go.Heatmap(
                z=ct.values,
                x=ct.columns.tolist(),
                y=ct.index.tolist(),
                text=ct.values,
                texttemplate="%{z:,.0f}",
                colorscale=[[0, "#F7FAFD"], [1, NAVY]],
                showscale=True,
            ))
            fig_cm.update_layout(
                title="Matriz de confusión (LLM vs Humano)",
                xaxis_title="Humano (gold)",
                yaxis_title="LLM (predicción)",
                height=380,
            )
            _grafico_tecnico(fig_cm, ejes=("x", "y"))
        else:
            st.info("No hay datos para la matriz de confusión.")

    # ── 5. Correcciones por categoría ──
    encabezado_grafico("Correcciones por categoría de odio")

    df_odio_corr = df_f[df_f["y_odio_bin"] == 1].dropna(subset=["y_categoria_final"]).copy()
    if not df_odio_corr.empty:
        corr_by_cat = (
            df_odio_corr.groupby("y_categoria_final")
            .agg(
                total=("message_uuid", "count"),
                corr_odio=("corrigio_odio", "sum"),
                corr_cat=("corrigio_categoria", "sum"),
                corr_int=("corrigio_intensidad", "sum"),
            )
            .reset_index()
        )
        corr_by_cat["Categoría"] = corr_by_cat["y_categoria_final"].map(
            lambda x: CATEGORIAS_LABELS.get(x, x)
        )
        corr_by_cat["% Corr. odio"] = (pd.to_numeric(corr_by_cat["corr_odio"], errors="coerce").fillna(0) / corr_by_cat["total"] * 100).round(1)
        corr_by_cat["% Corr. categoría"] = (pd.to_numeric(corr_by_cat["corr_cat"], errors="coerce").fillna(0) / corr_by_cat["total"] * 100).round(1)
        corr_by_cat["% Corr. intensidad"] = (pd.to_numeric(corr_by_cat["corr_int"], errors="coerce").fillna(0) / corr_by_cat["total"] * 100).round(1)

        corr_melted = corr_by_cat.melt(
            id_vars=["Categoría"],
            value_vars=["% Corr. odio", "% Corr. categoría", "% Corr. intensidad"],
            var_name="Tipo de corrección",
            value_name="%",
        )
        fig_corr_cat = px.bar(
            corr_melted, x="Categoría", y="%", color="Tipo de corrección",
            barmode="group",
            color_discrete_sequence=[NAVY, "#8AA4BF", "#4F6D8C"],
            title="% de correcciones humanas por categoría",
        )
        fig_corr_cat.update_layout(height=420, xaxis_tickangle=-25)
        _grafico_tecnico(fig_corr_cat)

    # ── 6. Análisis por anotador ──
    encabezado_grafico("Análisis por anotador")

    col_a1, col_a2 = st.columns(2)

    with col_a1:
        annot_counts = df_f["annotator_id"].value_counts().reset_index()
        annot_counts.columns = ["Anotador", "Mensajes"]
        fig_annot = px.bar(
            annot_counts, x="Anotador", y="Mensajes",
            color_discrete_sequence=[NAVY],
            title="Mensajes por anotador",
        )
        fig_annot.update_layout(height=350, showlegend=False)
        _grafico_tecnico(fig_annot)

    with col_a2:
        # Tasa de corrección por anotador
        corr_annot = (
            df_f.groupby("annotator_id")
            .agg(
                total=("message_uuid", "count"),
                corr_odio=("corrigio_odio", "mean"),
            )
            .reset_index()
        )
        corr_annot["% Corrigió odio"] = (pd.to_numeric(corr_annot["corr_odio"], errors="coerce").fillna(0) * 100).round(1)

        fig_corr_annot = px.bar(
            corr_annot, x="annotator_id", y="% Corrigió odio",
            color_discrete_sequence=[NAVY],
            title="% de veces que corrigió al LLM (clasif. odio)",
        )
        fig_corr_annot.update_layout(height=350, showlegend=False, xaxis_title="Anotador")
        _grafico_tecnico(fig_corr_annot)

    # ── 7. Label source & Split ──
    encabezado_grafico("Origen de la etiqueta y partición")

    col_s1, col_s2 = st.columns(2)

    with col_s1:
        source_counts = df_f["label_source"].value_counts().reset_index()
        source_counts.columns = ["Origen", "Cantidad"]
        source_counts["Origen"] = source_counts["Origen"].map({
            "llm_validated": "LLM validado por humano",
            "human_explicit": "Etiquetado humano explícito",
            "human_t24": "Muestra T2.4 (anotación humana)",
        }).fillna(source_counts["Origen"])
        fig_source = px.pie(
            source_counts, names="Origen", values="Cantidad",
            color_discrete_sequence=[NAVY, "#8AA4BF", "#4F6D8C"],
            title="Origen de la etiqueta final",
        )
        fig_source.update_layout(height=350)
        _grafico_tecnico(fig_source, ejes=())

    with col_s2:
        split_counts = df_f["split"].value_counts().reset_index()
        split_counts.columns = ["Partición", "Cantidad"]
        fig_split = px.pie(
            split_counts, names="Partición", values="Cantidad",
            color_discrete_map={"TRAIN": NAVY, "TEST": "#8AA4BF"},
            title="Partición de entrenamiento y prueba",
        )
        fig_split.update_layout(height=350)
        _grafico_tecnico(fig_split, ejes=())

    # ── 8. Tabla detalle ──
    encabezado_grafico("Tabla de datos completa")
    display_cols = [
        "platform_label", "message_uuid", "y_odio_final", "y_categoria_final",
        "y_intensidad_final",
        "llm_clasif", "llm_categoria", "llm_intensidad",
        "corrigio_odio", "corrigio_categoria", "corrigio_intensidad",
        "annotator_id", "label_source", "split",
    ]
    detalle = df_f[display_cols].rename(columns={
        "platform_label": "Plataforma",
        "message_uuid": "ID del mensaje",
        "y_odio_final": "Etiqueta final",
        "y_categoria_final": "Categoría final",
        "y_intensidad_final": "Intensidad final",
        "llm_clasif": "LLM clasif.",
        "llm_categoria": "LLM categoría",
        "llm_intensidad": "LLM intensidad",
        "corrigio_odio": "Corr. odio",
        "corrigio_categoria": "Corr. cat.",
        "corrigio_intensidad": "Corr. int.",
        "annotator_id": "Anotador",
        "label_source": "Origen",
        "split": "Partición",
    })
    tabla = detalle.copy()
    for campo in ("Intensidad final", "LLM intensidad"):
        tabla[campo] = tabla[campo].map(lambda n: fmt_int(n) if pd.notna(n) else "—")
    st.dataframe(tabla, use_container_width=True, hide_index=True, height=400)

    render_descargas_menu(
        section_key="dataset_gold",
        section_title="Dataset Gold",
        csv_items=[
            ("gold_filtrado", detalle),
            ("resumen_plataforma", locals().get("plat_summary_df")),
            ("correcciones_categoria", locals().get("corr_by_cat")),
            ("correcciones_anotador", locals().get("corr_annot")),
        ],
        fig_items=[
            {"title": "Muestras por plataforma", "fig": fig_plat if "fig_plat" in locals() else None, "kind": "plotly"},
            {"title": "Porcentaje de odio por plataforma", "fig": fig_plat_odio if "fig_plat_odio" in locals() else None, "kind": "plotly"},
            {"title": "Distribución odio/no odio", "fig": fig_odio if "fig_odio" in locals() else None, "kind": "plotly"},
            {"title": "Categorías finales", "fig": fig_cat if "fig_cat" in locals() else None, "kind": "plotly"},
            {"title": "Intensidad del odio", "fig": fig_int if "fig_int" in locals() else None, "kind": "plotly"},
            {"title": "Intensidad por categoría", "fig": fig_int_cat if "fig_int_cat" in locals() else None, "kind": "plotly"},
            {"title": "Tasa de corrección humana", "fig": fig_corr if "fig_corr" in locals() else None, "kind": "plotly"},
            {"title": "Matriz de confusión", "fig": fig_cm if "fig_cm" in locals() else None, "kind": "plotly"},
            {"title": "Correcciones por categoría", "fig": fig_corr_cat if "fig_corr_cat" in locals() else None, "kind": "plotly"},
            {"title": "Mensajes por anotador", "fig": fig_annot if "fig_annot" in locals() else None, "kind": "plotly"},
            {"title": "Corrección por anotador", "fig": fig_corr_annot if "fig_corr_annot" in locals() else None, "kind": "plotly"},
            {"title": "Origen de la etiqueta", "fig": fig_source if "fig_source" in locals() else None, "kind": "plotly"},
            {"title": "Partición de entrenamiento y prueba", "fig": fig_split if "fig_split" in locals() else None, "kind": "plotly"},
        ],
        bajo_demanda=True,
    )


_ETIQUETAS = {
    "Odio": ("#A32D2D", "#FFF"),
    "No odio": ("#D5DEE8", INK),
    "Dudoso": ("#E8C27A", "#5A4210"),
}
_NIVELES = {
    1: INT_LABEL["1"].replace("Baja", "Leve"),
    2: INT_LABEL["2"].replace("Media", "Ofensivo"),
    3: INT_LABEL["3"].replace("Alta", "Hostil o incitación"),
}


def _resumen_validado(df):
    """Resume la validación sin transportar identificadores ni campos de texto."""
    es_odio = df["y_odio_bin"].eq(1)
    etiquetas = pd.Series({
        "Odio": int(es_odio.sum()),
        "No odio": int(df["y_odio_final"].eq("No Odio").sum()),
        "Dudoso": int(df["y_odio_final"].eq("Dudoso").sum()),
    }, name="Mensajes").rename_axis("Etiqueta")
    plataforma = df["platform_label"].where(df["platform_label"].isin(["X", "YouTube"]), "Otra plataforma")
    plataformas = (
        pd.DataFrame({"Plataforma": plataforma, "Odio": es_odio})
        .groupby("Plataforma")["Odio"].agg(Mensajes="size", Odio="sum")
    )
    plataformas["% de odio"] = plataformas["Odio"] / plataformas["Mensajes"] * 100
    plataformas = plataformas.sort_values("% de odio", ascending=False)

    odio = df.loc[es_odio]
    categoria = odio["y_categoria_final"].map(CATEGORIAS_LABELS).rename("Categoría")
    categorias = categoria.value_counts().rename("Mensajes")
    nivel = pd.to_numeric(odio["y_intensidad_final"], errors="coerce")
    nivel = nivel.where(nivel.isin(_NIVELES))
    intensidad = nivel.value_counts().reindex(_NIVELES, fill_value=0).astype(int)
    por_categoria = pd.crosstab(categoria, nivel).reindex(columns=_NIVELES, fill_value=0)
    porcentajes = por_categoria.div(por_categoria.sum(axis=1), axis=0).mul(100)
    return etiquetas, plataformas, categorias, intensidad, por_categoria, porcentajes.sort_values(3, ascending=False)


def _barra_apilada(segmentos):
    partes = [
        f"<span style='width:{pct}%;background:{fondo};color:{color};text-align:center;overflow:hidden' "
        f"title='{escape(etiqueta)} · {fmt_pct(pct)}'>{fmt_pct(pct, 0) if pct >= 9 else ''}</span>"
        for etiqueta, pct, fondo, color in segmentos if pct > 0
    ]
    return "<div style='display:flex;border-radius:5px;overflow:hidden;line-height:24px;background:#F2F4F7'>" + "".join(partes) + "</div>"


def _leyenda(items):
    return "<div style='display:flex;gap:6px 16px;flex-wrap:wrap;margin:8px 0;font-size:13px'>" + "".join(
        f"<span><span style='display:inline-block;width:10px;height:10px;margin-right:5px;background:{color}'></span>{escape(label)}</span>"
        for label, color in items
    ) + "</div>"


def _filas_barras(serie, titulo, color, base, *, porcentajes=False):
    ancho = 100 if porcentajes else max(serie.max(), 1)
    formatear = fmt_pct if porcentajes else fmt_int
    rows = []
    for i, (label, n) in enumerate(serie.items()):
        rows.append(
            f"<div style='display:grid;grid-template-columns:minmax(110px,1.3fr) 1fr 68px;align-items:center;gap:8px;margin:7px 0;font-size:13px'>"
            f"<span>{escape(str(label))}</span><div style='background:#F2F4F7;border-radius:3px'>"
            f"<div style='width:{100*n/ancho}%;height:9px;border-radius:3px;background:{color if i == 0 else base}'></div></div>"
            f"<strong style='text-align:right'>{formatear(n)}</strong></div>"
        )
    st.markdown("".join(rows), unsafe_allow_html=True)
    colores = [color] + [base] * (len(serie) - 1)
    fig = go.Figure(go.Bar(
        x=serie.tolist(), y=serie.index.tolist(), orientation="h", marker_color=colores,
        text=[formatear(n) for n in serie], textposition="outside", cliponaxis=False,
        hovertemplate="%{y} · %{text}<extra></extra>",
    ))
    fig.update_layout(height=max(215, 90 + 36 * len(serie)), yaxis=dict(type="category", autorange="reversed"),
                      xaxis=dict(range=[0, ancho * 1.18], visible=False), margin=dict(l=20, r=46, t=24, b=20))
    return {"title": titulo, "fig": fig, "kind": "plotly"}


def _figura_apilada(titulo, frame, colores, nombres):
    fig = go.Figure()
    for clave in frame:
        fig.add_bar(
            x=frame[clave].tolist(), y=frame.index.tolist(), orientation="h",
            name=nombres[clave], marker_color=colores[clave],
            text=[fmt_pct(n) if n else "" for n in frame[clave]],
            hovertemplate="%{y} · %{fullData.name} · %{text}<extra></extra>",
        )
    fig.update_layout(barmode="stack", height=max(170, 95 + 36 * len(frame)),
                      yaxis=dict(type="category", autorange="reversed"),
                      xaxis=dict(range=[0, 100], visible=False), margin=dict(t=25, b=35, r=20),
                      legend=dict(orientation="h", y=-0.08))
    return {"title": titulo, "fig": fig, "kind": "plotly"}


def _titulo_validacion(pct, plataformas):
    fraccion = fmt_proporcion(pct)
    titulo = (
        "Uno de cada tres mensajes revisados es odio"
        if fraccion == "un tercio"
        else f"El {fraccion} de los mensajes revisados es odio"
        if fraccion.endswith("%")
        else f"{fraccion.capitalize()} de los mensajes revisados es odio"
    )
    if not plataformas.empty:
        plataforma, mayor = next(iter(plataformas.items()))
        proporcion = "casi la mitad" if 44 <= mayor < 50 else fmt_proporcion(mayor)
        titulo += f"; en {plataforma}, {proporcion}"
    return titulo


def _render_validacion(etiquetas, plataformas, total):
    pct = etiquetas.mul(100 / total).tolist()
    titulo = _titulo_validacion(pct[0], plataformas["% de odio"])
    encabezado_grafico(titulo, "Resultado de la validación humana.")
    segmentos = [(label, valor, *_ETIQUETAS[label]) for label, valor in zip(etiquetas.index, pct)]
    st.markdown(
        _barra_apilada(segmentos)
        + _leyenda((f"{label} · {fmt_int(n)}", _ETIQUETAS[label][0]) for label, n in etiquetas.items()),
        unsafe_allow_html=True,
    )
    barra = _figura_apilada(titulo, pd.DataFrame([pct], index=["Validación humana"], columns=etiquetas.index),
                           {k: v[0] for k, v in _ETIQUETAS.items()}, {k: k for k in etiquetas.index})
    fig_plat = _filas_barras(plataformas["% de odio"], "Odio por plataforma", "#A32D2D", "#D98C86", porcentajes=True)
    nota_fuente("% de odio sobre los mensajes validados de cada plataforma.")
    return [barra, fig_plat]


def _render_categorias(categorias, total_odio):
    if categorias.empty:
        encabezado_grafico("Tipo de odio", "Aún no hay categorías de odio registradas.")
        return []
    primeras = categorias.head(2)
    proporcion = fmt_proporcion(primeras.sum() / total_odio * 100)
    if len(primeras) == 2 and proporcion == "tres de cada cuatro":
        nombres = [nombre.split(" / ")[0].lower() for nombre in primeras.index]
        titulo = f"El odio {nombres[0]} y el {nombres[1]} suman {proporcion} casos"
    else:
        titulo = f"{categorias.index[0]} es la categoría más frecuente ({fmt_pct(categorias.iloc[0]/total_odio*100)})"
    encabezado_grafico(titulo, "Mensajes validados como odio, por categoría.")
    return [_filas_barras(categorias, titulo, NAVY, "#8AA4BF")]


def _render_intensidad(intensidad, porcentajes):
    if porcentajes.empty:
        encabezado_grafico("Intensidad por categoría", "Aún no hay datos de intensidad por categoría.")
        return []
    pct = intensidad.div(intensidad.sum()).mul(100)
    categoria, maximo = porcentajes.index[0], porcentajes[3].iloc[0]
    titulo = f"El odio {categoria.split(' / ')[0].lower()} es el que con más frecuencia llega a la hostilidad ({fmt_pct(maximo)})"
    encabezado_grafico(
        titulo,
        f"Intensidad de los mensajes de odio validados, por categoría. En total: {fmt_pct(pct[1])} leve, "
        f"{fmt_pct(pct[2])} ofensivo y {fmt_pct(pct[3])} hostil.",
    )
    st.markdown(_leyenda((nombre, INT_COLOR[str(n)]) for n, nombre in _NIVELES.items()), unsafe_allow_html=True)
    grid = "display:grid;grid-template-columns:minmax(105px,1fr) 3fr 72px;gap:10px;align-items:center;margin:6px 0;font-size:13px"
    filas = [f"<div style='{grid};font-weight:600'><span>Categoría</span><span>Intensidad</span><span style='text-align:right'>% hostil</span></div>"]
    for categoria, row in porcentajes.iterrows():
        segmentos = [
            (_NIVELES[n], row[n], INT_COLOR[str(n)], "#FFF" if n == 3 else INK)
            for n in _NIVELES
        ]
        filas.append(
            f"<div style='{grid}'><span>{escape(categoria)}</span>{_barra_apilada(segmentos)}"
            f"<strong style='color:#A32D2D;text-align:right'>{fmt_pct(row[3])}</strong></div>"
        )
    st.markdown("".join(filas), unsafe_allow_html=True)
    return [_figura_apilada(titulo, porcentajes, {n: INT_COLOR[str(n)] for n in _NIVELES}, _NIVELES)]


def render_dataset_validado_guest() -> None:
    """Presenta exclusivamente agregados de la validación humana."""
    cabecera, descargas = st.columns([6, 1])
    with cabecera:
        _render_section_header(
            "Dataset validado",
            "Mensajes revisados uno a uno por el equipo del proyecto. Es la referencia humana con la que se contrasta y mejora la clasificación automática.",
        )
    df = load_gold_full()
    if df.empty:
        st.info("Todavía no hay mensajes validados disponibles para mostrar.")
        return

    etiquetas, plataformas, categorias, intensidad, por_categoria, porcentajes = _resumen_validado(df)
    total = len(df)
    recuento = plataformas["Mensajes"]
    kpi_tarjetas([
        ("Mensajes validados", fmt_int(total), f"{fmt_int(recuento.get('X', 0))} de X · {fmt_int(recuento.get('YouTube', 0))} de YouTube"),
        *((label, fmt_int(n), f"{fmt_pct(n/total*100)} del total") for label, n in etiquetas.items()),
    ], value_colors=[NAVY, "#A32D2D"], color_detalle=MUTED)
    izquierda, derecha = st.columns(2)
    with izquierda, st.container(border=True):
        figuras = _render_validacion(etiquetas, plataformas, total)
    with derecha, st.container(border=True):
        figuras += _render_categorias(categorias, etiquetas["Odio"])
    with st.container(border=True):
        figuras += _render_intensidad(intensidad, porcentajes)

    intensidad_csv = por_categoria.rename(columns=_NIVELES).reset_index().melt(
        id_vars="Categoría", var_name="Intensidad", value_name="Mensajes"
    )
    with descargas:
        render_descargas_menu("dataset_validado", "Dataset validado", [
            ("resumen_por_etiqueta", etiquetas.reset_index()),
            ("resumen_por_categoria", categorias.reset_index()),
            ("intensidad_por_categoria", intensidad_csv),
            ("resumen_por_plataforma", plataformas.round(1).reset_index()),
        ], figuras, bajo_demanda=True)

    with st.expander("Cómo se validan los mensajes"):
        st.write(
            "Cada mensaje lo revisa una persona del equipo con un protocolo común: decide si es odio, no odio o dudoso y, "
            "si es odio, su categoría e intensidad. Los casos dudosos se discuten antes de cerrarse. Los datos no incluyen textos ni cuentas."
        )
    nota_fuente("Fuente: ReTo · Fundación CIEDES. Dataset validado por el equipo del proyecto.")


def render_gold_dataset_router() -> None:
    render_dataset_validado_guest()
    if not _is_viewer():
        with st.expander("Análisis técnico (administración)"):
            render_gold_dataset()
