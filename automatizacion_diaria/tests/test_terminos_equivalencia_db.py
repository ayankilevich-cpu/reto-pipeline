"""Equivalencia del recuento sobre PostgreSQL en una transacción de solo lectura.

Ejecutar con RETO_TEST_DB_REAL=1 y la configuración de PostgreSQL del dashboard.
"""

import os
import sys
from collections import Counter
from contextlib import nullcontext
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from components.constants import _expand_platforms
from db_utils import get_conn
from secciones import terminos_frecuentes as terminos


@pytest.mark.skipif(os.environ.get("RETO_TEST_DB_REAL") != "1", reason="Requiere la base real")
@pytest.mark.parametrize("plataformas", [(), ("x",)], ids=["por_defecto", "plataforma_x"])
def test_recuento_agrupado_equivale_al_recuento_por_fila(monkeypatch, plataformas):
    filtros = terminos.filtros_terminos(plataformas=plataformas)
    sql = """
        SELECT matched_terms FROM processed.mensajes
        WHERE matched_terms IS NOT NULL AND matched_terms != ''
          AND (is_candidate = TRUE OR has_hate_terms_match = TRUE)
    """
    params = ()
    if plataformas:
        sql += " AND platform IN %s"
        params = (tuple(_expand_platforms(list(plataformas))),)

    with get_conn() as conexion:
        conexion.set_session(readonly=True, isolation_level="REPEATABLE READ")
        por_fila = pd.read_sql(sql, conexion, params=params)
        monkeypatch.setattr(terminos, "_pooled_conn", lambda: nullcontext(conexion))
        agrupadas = terminos.load_terminos.__wrapped__(**filtros)

    assert len(por_fila) > 0
    assert len(por_fila) == int(agrupadas["n"].sum())

    referencia = Counter()
    for valor in por_fila["matched_terms"]:
        referencia.update(terminos._parse_and_normalize_matched_terms(valor))
    if terminos._contar_terminos(agrupadas) != referencia:
        pytest.fail("El Counter de SQL agrupado difiere del Counter obtenido fila a fila.")

    exclusiones = terminos.load_terminos_exclusion_set()
    filtrada = terminos._filter_counter_terminos_neutros(referencia, exclusiones)
    esperado, variantes_esperadas = terminos.agrupar_variantes(filtrada)

    def carga_medida(**argumentos):
        assert argumentos == filtros
        return agrupadas

    monkeypatch.setattr(terminos, "load_terminos", carga_medida)
    resultado, antes, excluidos, variantes = terminos.compute_terminos_counter.__wrapped__(
        **filtros, filtro_neutros=True,
    )
    incluidas = {canonico: set(items) for canonico, items in variantes.items()}
    incluidas_esperadas = {canonico: set(items) for canonico, items in variantes_esperadas.items()}
    if resultado != esperado or incluidas != incluidas_esperadas:
        pytest.fail("El resultado tras aplicar las exclusiones y variantes difiere del original.")
    assert antes == len(referencia)
    assert excluidos == len(exclusiones)
