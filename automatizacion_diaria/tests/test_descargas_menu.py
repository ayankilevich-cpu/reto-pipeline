"""Comportamiento del menú de descarga si falla el exportador de gráficos."""

import sys
from pathlib import Path
from unittest.mock import Mock

import pytest
from streamlit.testing.v1 import AppTest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from components import exports


@pytest.mark.parametrize("rol, mostrar_pdf_desactivado", [("viewer", False), ("admin", True)])
def test_menu_inmediato_cuando_kaleido_no_esta_disponible(monkeypatch, rol, mostrar_pdf_desactivado):
    conversion = Mock(side_effect=ValueError("La exportación de imágenes requiere kaleido."))
    monkeypatch.setattr(exports.pio, "to_image", conversion)
    app = AppTest.from_string("""
import pandas as pd
import plotly.graph_objects as go
from components.exports import render_descargas_menu

render_descargas_menu(
    "prueba_descargas",
    "Prueba de descargas",
    [("totales", pd.DataFrame({"Mensajes": [1]}))],
    [{"title": "Gráfico", "fig": go.Figure(go.Bar(y=[1]))}],
)
""")
    app.session_state["user_role"] = rol
    app.run()

    conversion.assert_called_once()
    assert not app.exception
    assert [boton.proto.label for boton in app.get("download_button")] == ["Totales"]
    pdf_desactivado = [boton for boton in app.button if boton.label == "Gráficos de la sección (PDF)"]
    assert [boton.proto.disabled for boton in pdf_desactivado] == ([True] if mostrar_pdf_desactivado else [])
    avisos = [aviso.value for aviso in app.caption if aviso.value.startswith("No disponible:")]
    assert bool(avisos) is mostrar_pdf_desactivado
