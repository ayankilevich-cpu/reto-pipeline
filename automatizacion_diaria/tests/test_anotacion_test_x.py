"""
test_anotacion_test_x.py — Lógica pura del módulo anotacion_test_x (sin BD ni Streamlit).
Ejecutar: pytest automatizacion_diaria/tests/ -v
"""
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent.parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))

import anotacion_test_x as m  # noqa: E402


# ---- anotaciones_requeridas ----

def test_simple_siempre_1():
    assert m.anotaciones_requeridas(False, []) == 1
    assert m.anotaciones_requeridas(False, [{"clasificacion": "ODIO"}]) == 1


def test_doble_incompleta_requiere_2():
    assert m.anotaciones_requeridas(True, []) == 2
    assert m.anotaciones_requeridas(True, [{"clasificacion": "NO_ODIO"}]) == 2


def test_doble_coincidente_requiere_2():
    a = [
        {"clasificacion": "NO_ODIO", "categoria_principal": None},
        {"clasificacion": "NO_ODIO", "categoria_principal": None},
    ]
    assert m.anotaciones_requeridas(True, a) == 2


def test_doble_distinta_clasificacion_requiere_3():
    a = [
        {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso"},
        {"clasificacion": "NO_ODIO", "categoria_principal": None},
    ]
    assert m.anotaciones_requeridas(True, a) == 3


def test_doble_odio_distinta_categoria_requiere_3():
    a = [
        {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso"},
        {"clasificacion": "ODIO", "categoria_principal": "odio_genero_identidad_orientacion"},
    ]
    assert m.anotaciones_requeridas(True, a) == 3


def test_doble_odio_misma_categoria_requiere_2():
    a = [
        {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico"},
        {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico"},
    ]
    assert m.anotaciones_requeridas(True, a) == 2


# ---- etiqueta_final ----

def test_etiqueta_final_1_anotacion():
    a = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None}
    result = m.etiqueta_final([a])
    assert result["clasificacion"] == "NO_ODIO"


def test_etiqueta_final_2_coincidentes():
    a1 = {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso", "intensidad": 2}
    a2 = {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso", "intensidad": 2}
    result = m.etiqueta_final([a1, a2])
    assert result is not None
    assert result["clasificacion"] == "ODIO"
    assert result["intensidad"] == 2


def test_etiqueta_final_2_discrepan():
    a1 = {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso", "intensidad": 2}
    a2 = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None}
    assert m.etiqueta_final([a1, a2]) is None


def test_etiqueta_final_3_con_mayoria():
    a1 = {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico", "intensidad": 1,
          "destinatario": "X", "colectivos": [], "insulto_identitario_generico": False,
          "tipo_cruce": None, "narrativas": [], "humor_flag": False, "observaciones": None}
    a2 = {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico", "intensidad": 3,
          "destinatario": "X", "colectivos": [], "insulto_identitario_generico": False,
          "tipo_cruce": None, "narrativas": [], "humor_flag": False, "observaciones": None}
    a3 = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None,
          "destinatario": None, "colectivos": [], "insulto_identitario_generico": False,
          "tipo_cruce": None, "narrativas": [], "humor_flag": False, "observaciones": None}
    result = m.etiqueta_final([a1, a2, a3])
    assert result is not None
    assert result["clasificacion"] == "ODIO"
    assert result["intensidad"] == 2  # mediana de [1, 3] (las dos que dicen ODIO)


def test_etiqueta_final_3_sin_mayoria():
    a1 = {"clasificacion": "ODIO",    "categoria_principal": "odio_etnico_cultural_religioso", "intensidad": 2}
    a2 = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None}
    a3 = {"clasificacion": "DUDOSO",  "categoria_principal": None, "intensidad": None}
    assert m.etiqueta_final([a1, a2, a3]) is None


def test_etiqueta_final_3_odio_mayoria_sin_mayoria_categoria():
    # 2 dicen ODIO pero con categorías distintas → sin_mayoria_categoria=True, categoria_principal=None
    _base = {"destinatario": "X", "colectivos": [], "insulto_identitario_generico": False,
             "tipo_cruce": None, "narrativas": [], "humor_flag": False, "observaciones": None}
    a1 = {"clasificacion": "ODIO", "categoria_principal": "odio_etnico_cultural_religioso",  "intensidad": 2, **_base}
    a2 = {"clasificacion": "ODIO", "categoria_principal": "odio_genero_identidad_orientacion", "intensidad": 1, **_base}
    a3 = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None, **_base}
    result = m.etiqueta_final([a1, a2, a3])
    assert result is not None
    assert result["clasificacion"] == "ODIO"
    assert result["categoria_principal"] is None
    assert result["sin_mayoria_categoria"] is True


def test_etiqueta_final_sin_mayoria_categoria_es_false_en_caso_normal():
    _base = {"destinatario": "X", "colectivos": [], "insulto_identitario_generico": False,
             "tipo_cruce": None, "narrativas": [], "humor_flag": False, "observaciones": None}
    a1 = {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico", "intensidad": 2, **_base}
    a2 = {"clasificacion": "ODIO", "categoria_principal": "odio_ideologico_politico", "intensidad": 2, **_base}
    a3 = {"clasificacion": "NO_ODIO", "categoria_principal": None, "intensidad": None, **_base}
    result = m.etiqueta_final([a1, a2, a3])
    assert result is not None
    assert result["sin_mayoria_categoria"] is False


# ---- validar_anotacion_test ----

def test_odio_sin_destinatario_da_error():
    errores = m.validar_anotacion_test(
        "ODIO", ["mujeres"], None, "odio_genero_identidad_orientacion", 2, ""
    )
    assert any("destinatario" in e.lower() for e in errores)


def test_odio_con_destinatario_valido():
    errores = m.validar_anotacion_test(
        "ODIO", ["mujeres"], None, "odio_genero_identidad_orientacion", 2, "mujeres en general"
    )
    assert errores == []


def test_no_odio_con_colectivos_es_valido():
    # En v23 se pueden marcar colectivos también con NO_ODIO
    errores = m.validar_anotacion_test("NO_ODIO", ["migrantes"], None, None, None, None)
    assert errores == []


def test_no_odio_sin_destinatario_es_valido():
    errores = m.validar_anotacion_test("NO_ODIO", [], None, None, None, "")
    assert errores == []


def test_odio_exige_colectivo_categoria_intensidad_y_destinatario():
    errores = m.validar_anotacion_test("ODIO", [], None, None, None, "")
    assert len(errores) == 4


# ---- normalizar_anotacion_test: colectivos con NO_ODIO ----

def test_normalizar_conserva_colectivos_con_no_odio():
    a = m.normalizar_anotacion_test(
        "NO_ODIO", None, ["migrantes", "mujeres"], False, None, None, None, [], False, None
    )
    assert a["colectivos"] == ["migrantes", "mujeres"]
    assert a["categoria_principal"] is None
    assert a["intensidad"] is None
