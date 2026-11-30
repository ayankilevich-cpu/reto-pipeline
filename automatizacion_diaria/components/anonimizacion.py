"""Protección de identificadores antes de mostrar o exportar datos del dashboard."""

from __future__ import annotations

import re
from typing import Any, Optional

MENCION_MASCARA = "@......."
ENLACE_MASCARA = "[enlace]"

_RE_MENCION = re.compile(r"[\w.+%+-]*@[\w.-]+")
_RE_URL = re.compile(r"(?:https?://|www\.|(?:x|twitter|youtube)\.com/|youtu\.be/)\S+", re.IGNORECASE)
_RE_X_STATUS = re.compile(
    r"^https?://(?:www\.|mobile\.)?(?:x|twitter)\.com/[^/]+/status(?:es)?/(\d+)",
    re.IGNORECASE,
)
_RE_ETIQUETA_PERSONA = re.compile(r"Anotador [1-9]\d*")
_COLUMNAS_IDENTIDAD = {
    "autor", "author", "usuario", "user", "user_name", "username", "screen_name", "email",
    "correo", "tweet_id", "platform_native_id", "native_id", "user_id", "autor_id",
    "author_id", "author_username", "author_id_anon", "author_username_anon", "id_autor",
    "url", "url_contexto", "url_original", "url_tuit", "url_de_tuit", "url_de_contexto",
    "tweet_url", "twitter_url", "permalink", "parent_id",
}
_COLUMNAS_PERSONA = {"annotator_id", "annotator", "anotador", "validador", "revisor", "reviewer"}
_COLUMNAS_MEDIO = {"source_media", "medio"}


def _vacio(valor: Any) -> bool:
    if valor is None:
        return True
    try:
        if valor != valor:
            return True
    except (TypeError, ValueError):
        pass
    return not str(valor).strip()


def _enmascarar_identificador(texto: str, valor: Any) -> str:
    if _vacio(valor):
        return texto
    clave = str(valor).strip().lstrip("@")
    if clave:
        return re.sub(r"(?<![\w@])" + re.escape(clave) + r"(?!\w)", MENCION_MASCARA, texto, flags=re.IGNORECASE)
    return texto


def _limpiador_texto():
    from components.medios import _patron_cuentas_medios, _resolucion_medios

    try:
        nombres, _, _ = _resolucion_medios()
        cuentas = _patron_cuentas_medios()
    except (OSError, ValueError, KeyError):
        nombres, cuentas = set(), None

    def limpiar(texto: Any, identificadores=()) -> str:
        if _vacio(texto):
            return ""
        t = _RE_URL.sub(ENLACE_MASCARA, str(texto))
        t = _RE_MENCION.sub(MENCION_MASCARA, t)
        if cuentas is not None:
            t = cuentas.sub(lambda m: m.group() if m.group() in nombres else MENCION_MASCARA, t)
        for valor in identificadores:
            t = _enmascarar_identificador(t, valor)
        return t

    return limpiar


def enmascarar_texto_ui(texto: Any, *, identificadores=()) -> str:
    """Oculta menciones, direcciones, enlaces y cuentas conocidas en texto libre."""
    return _limpiador_texto()(texto, identificadores)


def etiquetas_anonimas(identificadores) -> dict:
    """Asigna rótulos distintos y estables dentro de un conjunto de anotadores."""
    claves = sorted({valor for valor in identificadores if not _vacio(valor)}, key=str)
    etiquetas = {v: str(v) for v in claves if _RE_ETIQUETA_PERSONA.fullmatch(str(v))}
    disponibles = (f"Anotador {i}" for i in range(1, len(claves) * 2 + 1))
    ocupadas = set(etiquetas.values())
    for valor in claves:
        if valor not in etiquetas:
            etiquetas[valor] = next(e for e in disponibles if e not in ocupadas)
    return etiquetas


def tabla_publica(df):
    """Prepara una copia para tablas y CSV. Elimina autores y enlaces individuales."""
    from components.medios import _public_medio_label, medio_publico

    claves = {str(col).strip().casefold().replace(" ", "_"): col for col in df.columns}
    protegidas = [col for clave, col in claves.items() if clave in _COLUMNAS_IDENTIDAD]
    medios = [col for clave, col in claves.items() if clave in _COLUMNAS_MEDIO]
    personas = [col for clave, col in claves.items() if clave in _COLUMNAS_PERSONA]
    limpia = df.drop(columns=protegidas).copy()
    if limpia.empty:
        return limpia

    origen = claves.get("source_media", claves.get("medio"))
    identidad = [col for col in protegidas + personas if "url" not in str(col).casefold()]
    ids = None
    if origen is not None:
        acreditados = {v for v in df[origen].dropna().unique() if _public_medio_label(v) == v}
        valores_origen = df[origen].where(~df[origen].isin(acreditados))
        ids = [*identidad, origen]
    elif identidad:
        ids = identidad

    limpiar = _limpiador_texto()
    for col in limpia.select_dtypes(include=["object", "string", "category"]).columns:
        if col in medios or col in personas:
            continue
        clave = str(col).casefold()
        libre = re.search(r"texto|mensaje|motivo|comentario|content|justificaci|evidencia|ejemplo", clave)
        if ids and libre:
            elementos = df[identidad].itertuples(index=False, name=None) if identidad else (() for _ in range(len(df)))
            if origen is not None:
                elementos = (v + (o,) for v, o in zip(elementos, valores_origen, strict=True))
            limpia[col] = [limpiar(v, fila) if isinstance(v, str) else v
                           for v, fila in zip(limpia[col], elementos, strict=True)]
        else:
            strings = {v for v in limpia[col] if isinstance(v, str)}
            traduccion = {v: limpiar(v) for v in strings}
            limpia[col] = limpia[col].map(lambda v: traduccion.get(v, v) if isinstance(v, str) else v)

    plataforma = claves.get("platform", claves.get("plataforma", claves.get("platform_label")))
    plataformas = df[plataforma] if plataforma is not None else [None] * len(df)
    for col in medios:
        pares = list(zip(df[col], plataformas, strict=True))
        traduccion = {par: medio_publico(*par) for par in set(pares)}
        limpia[col] = [traduccion[par] for par in pares]
    for col in personas:
        limpia[col] = df[col].map(etiquetas_anonimas(df[col].dropna())).fillna("—")
    return limpia


def url_contexto_segura(url: Any) -> Optional[str]:
    """Normaliza enlaces de contexto para usos internos."""
    if _vacio(url):
        return None
    u = str(url).strip()
    if not u.lower().startswith(("https://", "http://")):
        return None
    m = _RE_X_STATUS.match(u)
    if m:
        return f"https://x.com/i/status/{m.group(1)}"
    if re.search(r"(?i)(?:x|twitter)\.com/", u):
        return None
    return u
