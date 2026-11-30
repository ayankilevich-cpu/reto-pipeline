"""Catálogo de nombres públicos y resolución de alias de medios."""

import json
import re
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple

import pandas as pd
import streamlit as st

from components.constants import PLATFORM_DISPLAY

_MEDIOS_JSON_PATH = Path(__file__).resolve().parents[1] / "medios_validos.json"

_MEDIOS_PENDIENTES_MAPA = {
    # TODO: Conciliar en medios_validos.json estas claves exactas del buscador anterior.
    '8Directo_',
    'CordobaBN',
    'EstrechoDigital',
    'LosBarriosHoy',
    'europapress',
    'motrildigital',
}

@st.cache_data(ttl=86400, max_entries=64)
def _load_valid_media_map() -> Tuple[Set[str], Dict[str, str]]:
    """Carga el JSON con los medios válidos y el mapeo handle → nombre.
    El JSON se genera a partir del Excel maestro y se despliega junto a la app.
    """
    with open(_MEDIOS_JSON_PATH, encoding="utf-8") as f:
        data = json.load(f)
    valid_names: Set[str] = set(data["valid_names"])
    handle_to_name: Dict[str, str] = data["handle_to_name"]
    return valid_names, handle_to_name


@st.cache_resource(ttl=3600, show_spinner=False)
def _resolucion_medios() -> tuple:
    nombres, cuentas = _load_valid_media_map()
    alias = {k.lstrip("@").casefold(): v for k, v in cuentas.items() if v in nombres}
    return nombres, cuentas, alias


def _public_medio_label(source_media: Any) -> Optional[str]:
    """Devuelve únicamente un nombre acreditado, incluso para un alias del Buscador."""
    if pd.isna(source_media):
        return None
    origen = str(source_media).strip()
    try:
        nombres, cuentas, alias = _resolucion_medios()
    except (OSError, ValueError, KeyError):
        return None
    nombre = cuentas.get(origen, origen)
    if nombre in nombres:
        return nombre
    return alias.get(origen.lstrip("@").casefold())


def medio_publico(source_media: Any, plataforma: str | None = None) -> str:
    """Nombre público o rótulo de conversaciones sin un medio acreditado."""
    nombre = _public_medio_label(source_media)
    if nombre:
        return nombre
    if isinstance(source_media, str) and source_media in ("Otras conversaciones", "Otras conversaciones en X", "Otras conversaciones en YouTube"):
        return source_media
    plataforma_publica = None
    if isinstance(plataforma, str):
        plataforma_publica = PLATFORM_DISPLAY.get(plataforma)
        if plataforma_publica is None and plataforma in PLATFORM_DISPLAY.values():
            plataforma_publica = plataforma
    return f"Otras conversaciones en {plataforma_publica}" if plataforma_publica else "Otras conversaciones"


@st.cache_data(ttl=3600, show_spinner=False)
def _catalogo_buscador() -> dict[str, str | None]:
    nombres, cuentas, _ = _resolucion_medios()
    return {fuente: _public_medio_label(fuente)
            for fuente in sorted(nombres | cuentas.keys() | _MEDIOS_PENDIENTES_MAPA)}


@st.cache_resource(ttl=3600, show_spinner=False)
def _patron_cuentas_medios() -> re.Pattern:
    _, cuentas, _ = _resolucion_medios()
    identificadores = {k.lstrip("@") for k in cuentas.keys() | _MEDIOS_PENDIENTES_MAPA}
    opciones = [re.escape(k) for k in sorted(identificadores, key=lambda k: (-len(k), k))
                if re.fullmatch(r"(?=.*\w)[\w.-]+", k)]
    return re.compile(r"(?<![\w@])(?:" + "|".join(opciones) + r")(?!\w)" if opciones else r"(?!)", re.IGNORECASE)


def fuentes_de_medios(opciones: dict, seleccion) -> tuple[str, ...] | None:
    """Argumentos estables de consulta a partir de los nombres públicos del selector."""
    mapa = opciones["medios_por_nombre"]
    return tuple(sorted({fuente for medio in seleccion for fuente in mapa.get(medio, ())})) or None
