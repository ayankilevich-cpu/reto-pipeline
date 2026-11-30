"""Los alias se agrupan por nombre público antes de aplicar el mínimo."""

from contextlib import nullcontext
from pathlib import Path
import sys

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from components import db_helpers, medios
from components.anonimizacion import MENCION_MASCARA, tabla_publica
from components.exports import df_to_csv_bytes


def _catalogo_prueba(monkeypatch):
    nombres = {"Diario de Prueba", "Revista de Prueba"}
    cuentas = {"@diario_prueba": "Diario de Prueba", "revista_prueba": "Revista de Prueba"}
    alias = {clave.lstrip("@").casefold(): nombre for clave, nombre in cuentas.items()}
    monkeypatch.setattr(medios, "_resolucion_medios", lambda: (nombres, cuentas, alias))
    monkeypatch.setattr(medios, "_patron_cuentas_medios", medios._patron_cuentas_medios.__wrapped__)


def test_selector_agrega_alias_y_excluye_cuentas_sin_medio(monkeypatch):
    _catalogo_prueba(monkeypatch)
    monkeypatch.setattr(db_helpers, "_pooled_conn", lambda: nullcontext(None))

    def read_sql(sql, conn, params=None):
        if "GROUP BY source_media" in sql:
            return pd.DataFrame({
                "source_media": ["DIARIO_PRUEBA", "Diario de Prueba", "@diario_prueba",
                                 "revista_prueba", "cuenta_sin_medio", None],
                "n": [40, 55, 5, 99, 1000, 300],
            })
        if "SELECT DISTINCT platform" in sql:
            return pd.DataFrame({"platform": ["x"]})
        if "SELECT DISTINCT priority" in sql:
            return pd.DataFrame({"priority": ["alta"]})
        return pd.DataFrame({"clasificacion_principal": ["ODIO"]})

    monkeypatch.setattr(db_helpers.pd, "read_sql", read_sql)
    for access_raw in (False, True):
        opciones = db_helpers.load_filter_options.__wrapped__(access_raw)
        assert opciones["medios"] == ["Diario de Prueba"]
        assert opciones["medios_por_nombre"] == {
            "Diario de Prueba": ["@diario_prueba", "DIARIO_PRUEBA", "Diario de Prueba"],
        }
        assert medios.fuentes_de_medios(opciones, ["Diario de Prueba"] * 2) == (
            "@diario_prueba", "DIARIO_PRUEBA", "Diario de Prueba",
        )


def test_tabla_y_csv_eliminan_identidad_y_nombran_medios(monkeypatch):
    _catalogo_prueba(monkeypatch)
    df = pd.DataFrame({
        "platform": ["x", "youtube"],
        "source_media": ["DIARIO_PRUEBA", "cuenta_sin_medio"],
        "author_username": ["autor_privado", "cuenta_sin_medio"],
        "url": ["https://x.com/autor_privado/status/100", None],
        "annotator_id": ["revisor_privado", "revisor_privado"],
        "content_original": ["autor_privado habla de @anonimo", "cuenta_sin_medio"],
    })
    salida = tabla_publica(df)
    assert salida["source_media"].tolist() == ["Diario de Prueba", "Otras conversaciones en YouTube"]
    assert salida["annotator_id"].tolist() == ["Anotador 1", "Anotador 1"]
    assert salida["content_original"].tolist() == [f"{MENCION_MASCARA} habla de {MENCION_MASCARA}", MENCION_MASCARA]
    assert {"url", "author_username"}.isdisjoint(salida.columns)
    csv = df_to_csv_bytes(df).decode("utf-8-sig")
    assert "Diario de Prueba" in csv and MENCION_MASCARA in csv
    assert not any(v in csv for v in ("DIARIO_PRUEBA", "cuenta_sin_medio", "autor_privado",
                                       "revisor_privado", "https://x.com/"))
