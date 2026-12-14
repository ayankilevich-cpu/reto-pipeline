#!/usr/bin/env bash
# ============================================================================
# sync_desde_cloud.sh — Sincroniza el Space de Hugging Face con el código
# modular de Streamlit Cloud (automatizacion_diaria/) y reaplica lo propio del
# Space (bloques «[HF Space]»: GA4 en dashboard.py y selector de idioma ES/EN en
# components/layout.py).
#
# Lo ejecuta automáticamente .github/workflows/sync_hf_space.yml en cada push a
# main que toque el dashboard. También se puede usar a mano desde el Mac:
#
#   .github/scripts/sync_desde_cloud.sh                     # copia + reaplica + verifica
#   .github/scripts/sync_desde_cloud.sh --commit "mensaje"  # además, commit local en el Space
#   .github/scripts/sync_desde_cloud.sh --push   "mensaje"  # commit + push (pide confirmación)
#
# Variables opcionales:
#   HF_DIR    copia local del Space   (por defecto ~/Developer/hf-proyectoreto)
#   RETO_SRC  código de Cloud         (por defecto automatizacion_diaria/ de este repo)
#
# Qué copia:   dashboard.py, secciones/, components/ y módulos auxiliares.
# Qué NO toca: logos (Git LFS), i18n.py, Dockerfile, requirements.txt, .streamlit/
#              y secretos (nunca se copian).
# Si el código de Cloud cambia y un anclaje de los bloques [HF Space] deja de
# existir, el script se detiene y restaura los archivos sin hacer commit.
#
# Sustituye a sync_hf.sh (obsoleto: copiaba el archivo único dashboard_v3.py).
# ============================================================================
set -euo pipefail

MODO="${1:-}"
MENSAJE="${2:-}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HF_DIR="$(cd "${HF_DIR:-$HOME/Developer/hf-proyectoreto}" && pwd)"
SRC="$(cd "${RETO_SRC:-$SCRIPT_DIR/../../automatizacion_diaria}" && pwd)"
DST="$HF_DIR/automatizacion_diaria"

rojo() { printf '\033[31m%s\033[0m\n' "$*"; }
verde() { printf '\033[32m%s\033[0m\n' "$*"; }

# ── Comprobaciones previas ──────────────────────────────────────────────────
[[ -f "$SRC/dashboard.py" && -d "$SRC/secciones" && -d "$SRC/components" ]] \
  || { rojo "No encuentro el código de Cloud en $SRC"; exit 1; }
[[ -f "$HF_DIR/Dockerfile" && -d "$HF_DIR/.git" ]] \
  || { rojo "$HF_DIR no es una copia del Space (falta Dockerfile o .git). Usa HF_DIR=/ruta/al/space"; exit 1; }
if [[ "$MODO" == "--commit" || "$MODO" == "--push" ]]; then
  [[ -n "$MENSAJE" ]] || { rojo "Falta el mensaje del commit"; exit 1; }
fi
cd "$HF_DIR"
SOLO_COMMIT=0
if ! git diff --quiet -- automatizacion_diaria/dashboard.py automatizacion_diaria/secciones \
     automatizacion_diaria/components; then
  if [[ -n "$MODO" ]] && grep -q "\[HF Space\]" "$DST/dashboard.py" "$DST/components/layout.py"; then
    # Cambios de una ejecución anterior sin flag: no se vuelve a copiar, solo se verifica y se hace commit.
    SOLO_COMMIT=1
  else
    rojo "Hay cambios sin commit en dashboard.py, secciones/ o components/ del Space. Revísalos antes."
    exit 1
  fi
fi
echo "Rama actual: $(git branch --show-current)"

ARCHIVOS=(dashboard.py anotacion_t24.py anotacion_test_x.py contexto_resumen_limpieza.py criterio_etiquetado.py
          semaforo_diario.py db_utils.py medios_validos.json terminos_exclusion_oficial.py
          terminos_excluidos_visualizacion.json)
if [[ $SOLO_COMMIT -eq 0 ]]; then
# Si algo falla a mitad, se restaura lo que había en git para no dejar el Space a medias.
trap 'rojo "Fallo durante la sincronización: restauro dashboard.py, secciones/ y components/ desde git."; git checkout -- automatizacion_diaria/dashboard.py automatizacion_diaria/secciones automatizacion_diaria/components 2>/dev/null || true' ERR
# ── 1. Copia del código de Cloud ────────────────────────────────────────────
for f in "${ARCHIVOS[@]}"; do
  cp "$SRC/$f" "$DST/$f"
done
# secciones/ y components/: copia exacta (sin cachés ni .DS_Store) y borrado de lo que ya no existe en Cloud.
python3 - "$SRC" "$DST" <<'PYCOPY'
import shutil, sys
from pathlib import Path
src, dst = Path(sys.argv[1]), Path(sys.argv[2])
def valido(p: Path) -> bool:
    return "__pycache__" not in p.parts and p.name != ".DS_Store" and p.suffix != ".pyc"
for d in ("secciones", "components"):
    origen = {p.relative_to(src / d) for p in (src / d).rglob("*") if p.is_file() and valido(p)}
    for rel in sorted(origen):
        destino = dst / d / rel
        destino.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src / d / rel, destino)
    if (dst / d).exists():
        for p in (dst / d).rglob("*"):
            if p.is_file() and valido(p) and p.relative_to(dst / d) not in origen:
                p.unlink()
                print(f"  borrado (ya no existe en Cloud): {d}/{p.relative_to(dst / d)}")
PYCOPY
verde "1/3 Código de Cloud copiado"

# ── 2. Reaplicar lo propio del Space ([HF Space]) ───────────────────────────
python3 - "$DST" <<'PYEOF'
import sys
from pathlib import Path

dst = Path(sys.argv[1])


def reemplazar(ruta: Path, viejo: str, nuevo: str, nombre: str) -> None:
    texto = ruta.read_text(encoding="utf-8")
    if texto.count(viejo) != 1:
        sys.exit(f"ERROR: no encuentro (o está repetido) el anclaje «{nombre}» en {ruta.name}. "
                 "El código de Cloud ha cambiado: hay que adaptar este script.")
    ruta.write_text(texto.replace(viejo, nuevo), encoding="utf-8")


# --- dashboard.py: GA4 + idioma por defecto ---
p = dst / "dashboard.py"
GA = '''# ============================================================
# [HF Space] Google Analytics 4 — propio del Space de Hugging Face
# ============================================================
# Traído del archivo único anterior (dashboard_v3_legacy.py). Inserta el script
# de GA4 directamente en el index.html que sirve Streamlit, evitando el iframe
# anidado de components.html (que bloquean Safari y los bloqueadores).
# Solo se activa en el Space (variable SPACE_ID, que HF define siempre) o si se
# fuerza con RETO_GA4=1; así Streamlit Cloud y las pruebas locales no lo inyectan.
GA_MEASUREMENT_ID = "G-8XCSPETH2L"
_GA_MARKER = "<!-- ga4-injected -->"


def _patch_streamlit_index_with_ga() -> None:
    try:
        index_path = Path(st.__file__).parent / "static" / "index.html"
        html = index_path.read_text(encoding="utf-8")
        if _GA_MARKER in html:
            return  # ya parcheado, no duplicar
        ga_snippet = f"""{_GA_MARKER}
<script async src="https://www.googletagmanager.com/gtag/js?id={GA_MEASUREMENT_ID}"></script>
<script>
  window.dataLayer = window.dataLayer || [];
  function gtag(){{dataLayer.push(arguments);}}
  gtag('js', new Date());
  gtag('config', '{GA_MEASUREMENT_ID}');
</script>
"""
        index_path.write_text(html.replace("</head>", ga_snippet + "</head>"), encoding="utf-8")
    except Exception as e:
        # No debe romper el arranque de la app si algo falla.
        print(f"[GA4] No se pudo parchear index.html: {e}")


if os.environ.get("SPACE_ID") or os.environ.get("RETO_GA4") == "1":
    _patch_streamlit_index_with_ga()

'''
ANCLA_CONFIG = '''# ============================================================
# CONFIG
# ============================================================
st.set_page_config('''
reemplazar(p, ANCLA_CONFIG, GA + ANCLA_CONFIG, "CONFIG / st.set_page_config")
ANCLA_OPT = 'st.set_option("client.showErrorDetails", "none")\n'
reemplazar(p, ANCLA_OPT, ANCLA_OPT + '''
# [HF Space] Idioma de la interfaz pública (selector ES/EN en la barra lateral; ver i18n.py).
if "lang" not in st.session_state:
    st.session_state["lang"] = "es"
''', "st.set_option(showErrorDetails)")
if "\nimport os\n" not in p.read_text(encoding="utf-8"):
    sys.exit("ERROR: dashboard.py ya no importa os (lo necesita el bloque GA4).")

# --- components/layout.py: menú, lema y selector de idioma ---
p = dst / "components" / "layout.py"
reemplazar(p, '''    if not _is_viewer():
        return section
    _labels = {''', '''    if not _is_viewer():
        return section
    # [HF Space] Traducción del menú del perfil público (i18n.py).
    if st.session_state.get("lang") == "en":
        from i18n import translate_section_label
        return translate_section_label(section)
    _labels = {''', "_nav_section_label")
reemplazar(p, '''    st.sidebar.caption("Red de Tolerancia contra los delitos de odio")
''', '''    # [HF Space] Lema traducible para el perfil público (i18n.py). Se sincroniza
    # antes con el selector para que el lema cambie en la misma recarga.
    from i18n import t as _t
    if st.session_state.get("lang_selector") in ("Español", "English"):
        st.session_state["lang"] = "en" if st.session_state["lang_selector"] == "English" else "es"
    st.sidebar.caption(_t("tagline") if _is_viewer() else "Red de Tolerancia contra los delitos de odio")
''', "lema de la barra lateral")
reemplazar(p, '''            st.session_state["user_name"] = None
            st.rerun()
    else:
        st.sidebar.button("Cerrar sesión"''', '''            st.session_state["user_name"] = None
            st.rerun()

        # [HF Space] Selector de idioma ES/EN del perfil público (traído de dashboard_v3_legacy.py).
        _lang_options = {"Español": "es", "English": "en"}
        _current_label = "Español" if st.session_state.get("lang", "es") == "es" else "English"
        _selected = st.sidebar.selectbox(
            _t("lang_selector_label"),
            options=list(_lang_options.keys()),
            index=list(_lang_options.keys()).index(_current_label),
            key="lang_selector",
        )
        st.session_state["lang"] = _lang_options[_selected]
    else:
        st.sidebar.button("Cerrar sesión"''', "botón Iniciar sesión / Cerrar sesión")
PYEOF
verde "2/3 Bloques [HF Space] reaplicados (GA4 + idioma)"
trap - ERR
else
  verde "1-2/3 Se usan los cambios ya copiados en la ejecución anterior"
fi

# ── 3. Verificación ─────────────────────────────────────────────────────────
find "$DST/secciones" "$DST/components" -name '__pycache__' -prune -exec rm -rf {} + 2>/dev/null || true
PYTHONDONTWRITEBYTECODE=1 python3 - "$DST" <<'PYEOF'
import ast, sys
from pathlib import Path
dst = Path(sys.argv[1])
fallos = []
for f in [dst / "dashboard.py", *dst.glob("secciones/*.py"), *dst.glob("components/*.py")]:
    try:
        ast.parse(f.read_text(encoding="utf-8"), str(f))
    except SyntaxError as e:
        fallos.append(f"{f.name}: {e}")
if fallos:
    sys.exit("ERROR de sintaxis:\n" + "\n".join(fallos))
PYEOF
if grep -rnE "/Users/|postgres(ql)?://[^\"' ]*:[^\"' @]+@" "$DST/dashboard.py" "$DST/secciones" "$DST/components" \
     --include=*.py | grep -v "Parsea postgresql://user:pass@"; then
  rojo "Aparecen rutas del Mac o URLs con contraseña en el código copiado. No sigo."
  exit 1
fi
verde "3/3 Sintaxis correcta y sin rutas locales ni secretos"

echo
git status --short -- automatizacion_diaria | grep -v "logos/" || true
RUTAS_SYNC=(automatizacion_diaria/dashboard.py automatizacion_diaria/secciones automatizacion_diaria/components)
for f in "${ARCHIVOS[@]}"; do RUTAS_SYNC+=("automatizacion_diaria/$f"); done
if [[ -z "$(git status --porcelain -- "${RUTAS_SYNC[@]}")" ]]; then
  verde "Sin cambios: el Space ya estaba al día con Cloud."
  exit 0
fi

# ── Commit / push opcionales ────────────────────────────────────────────────
if [[ "$MODO" == "--commit" || "$MODO" == "--push" ]]; then
  git add automatizacion_diaria/dashboard.py automatizacion_diaria/secciones automatizacion_diaria/components
  for f in "${ARCHIVOS[@]}"; do git add "automatizacion_diaria/$f"; done
  git commit -m "$MENSAJE"
  verde "Commit hecho en $(git branch --show-current)."
fi
if [[ "$MODO" == "--push" ]]; then
  read -r -p "¿Publicar ahora en el Space de HF (git push origin $(git branch --show-current))? [s/N] " r
  if [[ "$r" == "s" || "$r" == "S" ]]; then
    git push origin "$(git branch --show-current)"
    verde "Publicado. Revisa los Logs del Space y la web de CIEDES."
  else
    echo "No se ha publicado."
  fi
fi
[[ -z "$MODO" ]] && echo "Revisa los cambios con 'git -C \"$HF_DIR\" diff' y, si están bien, repite con --commit \"mensaje\""
exit 0
