#!/usr/bin/env bash
# run.sh — запуск бота прямо из текущей папки (без systemd)

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env"
BINARY="${SCRIPT_DIR}/target/release/torrent-bot"

# ── .env ───────────────────────────────────────────────────────────────────
if [[ ! -f "${ENV_FILE}" ]]; then
    cat > "${ENV_FILE}" << 'ENVEOF'
TELEGRAM_BOT_TOKEN=YOUR_TOKEN_HERE
# ALLOWED_USERS=9054341629
# DOWNLOAD_DIR=./downloads
# DB_PATH=./torrents.db
# FILE_MANAGER=nautilus
# RUST_LOG=info
ENVEOF
    chmod 600 "${ENV_FILE}"
    echo "⚠  Создан ${ENV_FILE} — заполни TELEGRAM_BOT_TOKEN и запусти снова."
    exit 0
fi

if grep -q "YOUR_TOKEN_HERE" "${ENV_FILE}"; then
    echo "❌ Заполни TELEGRAM_BOT_TOKEN в ${ENV_FILE}"
    exit 1
fi

# ── Загружаем .env в окружение ─────────────────────────────────────────────
set -o allexport
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +o allexport

# ── Сборка если нет бинарника или передан --build ──────────────────────────
if [[ "${1:-}" == "--build" ]] || [[ ! -x "${BINARY}" ]]; then
    echo "==> Собираем..."
    cd "${SCRIPT_DIR}"
    cargo build --release
fi

# ── Запуск ─────────────────────────────────────────────────────────────────
cd "${SCRIPT_DIR}"
echo "==> Запускаем torrent-bot (Ctrl+C для остановки)"
exec "${BINARY}"