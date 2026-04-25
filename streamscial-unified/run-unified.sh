#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${ROOT_DIR}/.venv"
HOST="${HOST:-0.0.0.0}"
PORT="${PORT:-8000}"
RELOAD="${RELOAD:-true}"
if [ "${HOST}" = "0.0.0.0" ] || [ "${HOST}" = "::" ]; then
  DISPLAY_HOST="localhost"
else
  DISPLAY_HOST="${HOST}"
fi

cd "${ROOT_DIR}"

if ! command -v python3 >/dev/null 2>&1; then
  echo "Error: python3 is required but was not found in PATH." >&2
  exit 1
fi

if [ ! -d "${VENV_DIR}" ]; then
  echo "Creating virtual environment at ${VENV_DIR}..."
  python3 -m venv "${VENV_DIR}"
fi

# shellcheck disable=SC1091
source "${VENV_DIR}/bin/activate"

echo "Installing/updating project dependencies..."
python -m pip install --upgrade pip >/dev/null
python -m pip install -e .

UVICORN_ARGS=(streamscial_unified.main:app --host "${HOST}" --port "${PORT}")
if [ "${RELOAD}" = "true" ]; then
  UVICORN_ARGS+=(--reload)
fi

echo "Starting Streamscial Unified (listening on ${HOST}:${PORT}) ..."
echo "Open in browser: http://${DISPLAY_HOST}:${PORT}"
exec uvicorn "${UVICORN_ARGS[@]}"
