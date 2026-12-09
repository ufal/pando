#!/usr/bin/env bash
# Build pando and install its commands (pando, pando-index, pando-check,
# pando-server, pando-build-ud). Run from the repository root.
#
#   ./install.sh                      build (Release) and install into ~/.local/bin
#   ./install.sh --prefix /usr/local  install elsewhere (may need sudo)
#   ./install.sh --no-install         build only: ./build/pando, ./build/pando-index, …
#   ./install.sh --ud                 also download the latest Universal Dependencies
#                                     release and index it (~/ud-data/pando_idx)
#   ./install.sh --ud-dir DIR         … into DIR instead (implies --ud)
#   ./install.sh --flexencoder PATH   … read UD with flexencoder (default: flexencoder on
#                                     PATH, if any): coreference / discourse layers too
#   ./install.sh --test               run the test suite after building
#
#   ./install.sh --allow-no-re2       build without RE2 (regexes on PCRE2 alone: a quick local build;
#                                     --allow-std-regex is the old name of this flag)
#
# Needs CMake >= 3.16, a C++17 compiler, RE2 (brew install re2 / apt install libre2-dev /
# dnf install re2-devel) and PCRE2 (brew install pcre2 / apt install libpcre2-dev /
# dnf install pcre2-devel).
set -euo pipefail

cd "$(dirname "$0")"

PREFIX="${HOME}/.local"
INSTALL=1
UD=0
UD_DIR=""
FLEXENCODER=""
TEST=0
BUILD_DIR=build
RE2_MODE=ON
while [[ $# -gt 0 ]]; do
  case "$1" in
    --prefix) PREFIX="$2"; shift 2 ;;
    --no-install) INSTALL=0; shift ;;
    --ud) UD=1; shift ;;
    --ud-dir) UD=1; UD_DIR="$2"; shift 2 ;;
    --flexencoder) FLEXENCODER="$2"; shift 2 ;;
    --test) TEST=1; shift ;;
    --build-dir) BUILD_DIR="$2"; shift 2 ;;
    --allow-no-re2|--allow-std-regex) RE2_MODE=AUTO; shift ;;
    -h|--help) sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "unknown option: $1 (see ./install.sh --help)" >&2; exit 2 ;;
  esac
done

need() { command -v "$1" >/dev/null 2>&1 || { echo "error: $1 not found — $2" >&2; exit 1; }; }
need cmake "install CMake (brew install cmake / apt install cmake)"
if ! command -v c++ >/dev/null 2>&1 && ! command -v clang++ >/dev/null 2>&1 && ! command -v g++ >/dev/null 2>&1; then
  echo "error: no C++ compiler — install Xcode command line tools (xcode-select --install) or build-essential" >&2
  exit 1
fi

jobs() { sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo 4; }

CMAKE_ARGS=(-DCMAKE_BUILD_TYPE=Release -DPANDO_USE_RE2=$RE2_MODE)
re2_missing() {
  echo "RE2 not found — install it (brew install re2 / apt install libre2-dev / dnf install re2-devel)." >&2
  echo "Without it regex queries run on PCRE2 alone." >&2
  if [[ $RE2_MODE == ON ]]; then
    echo "error: RE2 is required (or build anyway with --allow-no-re2)" >&2
    exit 1
  fi
  echo "warning: building without RE2 (--allow-no-re2): regexes run on PCRE2 alone" >&2
}
if command -v brew >/dev/null 2>&1; then
  CMAKE_ARGS+=("-DCMAKE_PREFIX_PATH=$(brew --prefix)")
  brew list re2 >/dev/null 2>&1 || re2_missing
elif command -v pkg-config >/dev/null 2>&1 && ! pkg-config --exists re2; then
  re2_missing
fi

pcre2_missing() {
  echo "error: PCRE2 not found — install it (brew install pcre2 / apt install libpcre2-dev / dnf install pcre2-devel)." >&2
  exit 1
}
if command -v brew >/dev/null 2>&1; then
  brew list pcre2 >/dev/null 2>&1 || pcre2_missing
elif command -v pkg-config >/dev/null 2>&1 && ! pkg-config --exists libpcre2-8; then
  pcre2_missing
fi

echo "==> configure (${BUILD_DIR})"
mkdir -p "$BUILD_DIR"
if ! cmake -S . -B "$BUILD_DIR" "${CMAKE_ARGS[@]}" > "$BUILD_DIR/configure.log" 2>&1; then
  tail -30 "$BUILD_DIR/configure.log" >&2
  echo "error: configure failed (full log: $BUILD_DIR/configure.log)" >&2
  exit 1
fi
grep -E 'pando (regex engine|PCRE2)' "$BUILD_DIR/configure.log" || true
echo "==> build"
cmake --build "$BUILD_DIR" -j"$(jobs)"

if [[ $TEST -eq 1 ]]; then
  echo "==> test"
  (cd "$BUILD_DIR" && ctest -j"$(jobs)" --output-on-failure) || echo "warning: some tests failed"
fi

BIN="$PWD/$BUILD_DIR"
if [[ $INSTALL -eq 1 ]]; then
  echo "==> install into ${PREFIX}"
  cmake --install "$BUILD_DIR" --prefix "$PREFIX" >/dev/null
  BIN="$PREFIX/bin"
  case ":$PATH:" in
    *":$BIN:"*) ;;
    *) echo "note: $BIN is not on your PATH — add it, e.g.: echo 'export PATH=\"$BIN:\$PATH\"' >> ~/.zshrc" ;;
  esac
fi

if [[ $UD -eq 1 ]]; then
  echo "==> Universal Dependencies corpus"
  UD_ARGS=(--pando-index "$BIN/pando-index")
  [[ -n "$UD_DIR" ]] && UD_ARGS+=(--data-dir "$UD_DIR")
  [[ -n "$FLEXENCODER" ]] && UD_ARGS+=(--flexencoder "$FLEXENCODER")
  python3 scripts/build_ud_corpus.py "${UD_ARGS[@]}"
fi

echo
echo "pando is ready: $BIN/pando"
if [[ $UD -eq 1 ]]; then
  echo "  $BIN/pando ${UD_DIR:-~/ud-data}/pando_idx '[upos=\"VERB\"]' --total"
else
  echo "  sample corpus: $BIN/pando-index test/data/sample.conllu /tmp/sample_idx"
  echo "                 $BIN/pando /tmp/sample_idx '[upos=\"VERB\"]' --total"
  echo "  all of UD:     ./install.sh --ud   (or: $BIN/pando-build-ud)"
fi
