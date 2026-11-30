"""Familias, variantes y etiquetas del ranking de términos."""

from collections import Counter

from components.anonimizacion import MENCION_MASCARA, enmascarar_texto_ui

# Añade nuevas familias con su etiqueta y color. Usa claves normalizadas, sin
# tildes, en TERMINO_FAMILIA y ETIQUETA_MOSTRAR. Incorpora en VARIANTES solo
# equivalencias validadas, apuntando directamente al término canónico.
FAMILIAS = {
    "deshumanizacion": ("Deshumanización", "#A32D2D"),
    "insultos": ("Insultos y vulgaridades", "#C2793A"),
    "politicas": ("Etiquetas políticas", "#1F4E79"),
    "criminalizacion": ("Criminalización y violencia", "#4F6D8C"),
    "otros": ("Otros", "#8A94A3"),
}

TERMINO_FAMILIA = {
    "basura": "deshumanizacion", "gentuza": "deshumanizacion", "escoria": "deshumanizacion",
    "perro": "deshumanizacion", "parasito": "deshumanizacion",
    "chusma": "deshumanizacion", "cancer": "deshumanizacion",
    "mierda": "insultos", "puta": "insultos", "culo": "insultos", "maricon": "insultos",
    "sinverguenza": "insultos", "pinche": "insultos", "ridiculo": "insultos", "inutil": "insultos",
    "tonto": "insultos", "miserable": "insultos", "huevos": "insultos", "subnormal": "insultos",
    "payaso": "insultos", "vago": "insultos", "ignorante": "insultos",
    "cobarde": "insultos", "psicopata": "insultos",
    "facha": "politicas", "trump": "politicas", "vox": "politicas", "izquierda": "politicas",
    "fascistas": "politicas", "zurdos": "politicas", "derecha": "politicas",
    "zapatero": "politicas", "israel": "politicas", "feminazi": "politicas", "socialista": "politicas",
    "criminal": "criminalizacion", "delincuentes": "criminalizacion", "terroristas": "criminalizacion",
    "asesinos": "criminalizacion", "guerra": "criminalizacion", "ladron": "criminalizacion",
    "corrupcion": "criminalizacion", "carcel": "criminalizacion", "ilegal": "criminalizacion",
    "corrupto": "criminalizacion",
    "verguenza": "otros",
}

VARIANTES = {
    "fachas": "facha",
    "basura de": "basura",
    "puto": "puta",
    "sinverguenzas": "sinverguenza",
    "criminales": "criminal",
    "vagos": "vago",
    "perros": "perro",
    "parasitos": "parasito",
    "feminazis": "feminazi",
    "ladrones": "ladron",
    "inutiles": "inutil",
    "tontos": "tonto",
    "miserables": "miserable",
    "ilegales": "ilegal",
    "subnormales": "subnormal",
    "corruptos": "corrupto",
    "cobardes": "cobarde",
    "ignorantes": "ignorante",
    "socialistas": "socialista",
    "mierda de": "mierda",
    "verguenza de": "verguenza",
    "pedazo de": "pedazo",
}

ETIQUETA_MOSTRAR = {
    "cancer": "cáncer", "carcel": "cárcel", "corrupcion": "corrupción",
    "inutil": "inútil", "inutiles": "inútiles", "israel": "Israel", "ladron": "ladrón",
    "maricon": "maricón", "parasito": "parásito", "parasitos": "parásitos",
    "psicopata": "psicópata", "ridiculo": "ridículo",
    "sinverguenza": "sinvergüenza", "sinverguenzas": "sinvergüenzas",
    "verguenza": "vergüenza", "verguenza de": "vergüenza de", "zapatero": "Zapatero",
}


def ocultar_menciones(texto: str) -> str:
    if texto.startswith("@"):
        return MENCION_MASCARA
    return enmascarar_texto_ui(texto)


def familia_de(termino: str) -> str:
    return TERMINO_FAMILIA.get(termino, "otros")


def etiqueta(termino: str) -> str:
    return ocultar_menciones(ETIQUETA_MOSTRAR.get(termino, termino))


def agrupar_variantes(counter: Counter[str]) -> tuple[Counter[str], dict[str, list[str]]]:
    agrupado = Counter()
    incluidas = {}
    for termino, menciones in counter.items():
        canonico = VARIANTES.get(termino, termino)
        agrupado[canonico] += menciones
        if canonico != termino:
            incluidas.setdefault(canonico, []).append(termino)
    return agrupado, incluidas
