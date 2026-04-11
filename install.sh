#!/usr/bin/env bash
# install.sh — збирає проект і реєструє systemd user-сервіс
# Використання:
#   ./install.sh            — зібрати і встановити
#   ./install.sh --no-build — тільки оновити .env / unit і перезапустити
#   ./install.sh --uninstall

set -euo pipefail

SERVICE_NAME="torrent-bot"
BINARY_NAME="torrent-bot"
INSTALL_DIR="${HOME}/.local/bin"
SERVICE_DIR="${HOME}/.config/systemd/user"
SERVICE_FILE="${SERVICE_DIR}/${SERVICE_NAME}.service"

# Директорія де лежить цей скрипт (корінь проекту)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${SCRIPT_DIR}/.env"

# ── Видалення ──────────────────────────────────────────────────────────────
if [[ "${1:-}" == "--uninstall" ]]; then
    echo "==> Зупиняємо та видаляємо сервіс..."
    systemctl --user stop    "${SERVICE_NAME}" 2>/dev/null || true
    systemctl --user disable "${SERVICE_NAME}" 2>/dev/null || true
    rm -f "${SERVICE_FILE}"
    systemctl --user daemon-reload
    rm -f "${INSTALL_DIR}/${BINARY_NAME}"
    echo "✓ Видалено."
    exit 0
fi

# ── .env — створити якщо не існує, НЕ перезаписуємо якщо вже є ────────────
if [[ ! -f "${ENV_FILE}" ]]; then
    cat > "${ENV_FILE}" << 'ENVEOF'
TELEGRAM_BOT_TOKEN=YOUR_TOKEN_HERE
# ALLOWED_USERS=54349629
# DOWNLOAD_DIR=/home/user/Downloads/torrents
# DB_PATH=/home/user/.local/share/torrent-bot/torrents.db
# FILE_MANAGER=nautilus
# RUST_LOG=info
ENVEOF
    chmod 600 "${ENV_FILE}"
    echo ""
    echo "⚠  Створено ${ENV_FILE}"
    echo "   Заповни TELEGRAM_BOT_TOKEN і запусти скрипт знову!"
    echo ""
    exit 0
fi

# Перевіряємо чи токен не дефолтний
if grep -q "YOUR_TOKEN_HERE" "${ENV_FILE}"; then
    echo "❌ Заповни TELEGRAM_BOT_TOKEN у файлі ${ENV_FILE}"
    exit 1
fi

# ── Збірка (пропускаємо якщо --no-build) ───────────────────────────────────
if [[ "${1:-}" != "--no-build" ]]; then
    echo "==> Збираємо release-бінарник..."
    cd "${SCRIPT_DIR}"
    cargo build --release
fi

# ── Зупиняємо якщо вже запущено ────────────────────────────────────────────
systemctl --user stop "${SERVICE_NAME}" 2>/dev/null || true

# ── Встановлення бінарника ─────────────────────────────────────────────────
echo "==> Встановлюємо бінарник у ${INSTALL_DIR}..."
mkdir -p "${INSTALL_DIR}"
install -m 755 "${SCRIPT_DIR}/target/release/${BINARY_NAME}" "${INSTALL_DIR}/${BINARY_NAME}"

export PATH="${INSTALL_DIR}:${PATH}"

# ── Systemd user-сервіс ────────────────────────────────────────────────────
echo "==> Оновлюємо systemd user-сервіс..."
mkdir -p "${SERVICE_DIR}"

cat > "${SERVICE_FILE}" << EOF
[Unit]
Description=Torrent Bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
EnvironmentFile=${ENV_FILE}
ExecStart=${INSTALL_DIR}/${BINARY_NAME}
WorkingDirectory=${SCRIPT_DIR}
Restart=on-failure
RestartSec=5s
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=default.target
EOF

# ── Активація ─────────────────────────────────────────────────────────────
systemctl --user daemon-reload
systemctl --user enable --now "${SERVICE_NAME}"

echo ""
echo "✓ Готово! Корисні команди:"
echo "  journalctl --user -u ${SERVICE_NAME} -f   # логи"
echo "  systemctl  --user status ${SERVICE_NAME}  # статус"
echo "  systemctl  --user restart ${SERVICE_NAME} # перезапуск"
echo "  ./install.sh --no-build                   # оновити без перекомпіляції"
echo "  ./install.sh --uninstall                  # видалити"

# Підказка для автозапуску без сесії
if ! loginctl show-user "${USER}" 2>/dev/null | grep -q "Linger=yes"; then
    echo ""
    echo "💡 Щоб сервіс працював без активної сесії:"
    echo "   loginctl enable-linger ${USER}"
fi