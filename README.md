# 🚢 Galleon

**Galleon** is a high-performance, lightweight Telegram bot written in **Rust** for managing torrents on remote servers, NAS, or Mini-PCs.

Unlike heavy web interfaces, Galleon allows you to control your downloads directly through Telegram with a snappy, interactive UI.

## ✨ Features

*   **🚀 Built for Speed:** Powered by `librqbit` and Rust's async ecosystem.
*   **📱 Interactive UI:** Fully managed via Telegram inline buttons—no commands to memorize.
*   **📂 Selective Download:** View files inside a torrent and pick only what you need.
*   **📊 Traffic Monitoring:** Track your download/upload stats (daily, weekly, monthly).
*   **🔒 Secure:** Access control via a whitelist of Telegram User IDs.
*   **💾 Persistent:** Automatically restores active downloads after a server reboot using an SQLite backend.
*   **⚡ Optimized:** Uses `DashMap` for lock-free concurrency and `sqlx` with WAL mode for high-performance database operations.

## 🛠 Installation

### Option 1: Using Docker (Recommended)

1.  **Clone the repository:**
    ```bash
    git clone
    cd galleon
    ```

2.  **Configure environment variables:**
    Copy the example config and edit it with your bot token and User ID:
    ```bash
    cp .env.example .env
    nano .env
    ```

3.  **Launch:**
    ```bash
    docker-compose up -d
    ```

### Option 2: Manual Build (Rust required)

1.  Install system dependencies (OpenSSL, SQLite):
    ```bash
    sudo apt update && sudo apt install pkg-config libssl-dev libsqlite3-dev
    ```
2.  Build the project:
    ```bash
    cargo build --release
    ```
3.  Run the binary:
    ```bash
    ./target/release/torrent-bot
    ```

## ⚙️ Configuration (`.env`)

| Variable | Description | Default |
| :--- | :--- | :--- |
| `TELEGRAM_BOT_TOKEN` | Your bot token from @BotFather | `required` |
| `ALLOWED_USERS` | Comma-separated Telegram UIDs | `required` |
| `DOWNLOAD_DIR` | Path where files will be saved | `./downloads` |
| `DB_PATH` | Path to the SQLite database | `torrents.db` |
| `FILE_MANAGER` | App to open folders (e.g., `pcmanfm`, `thunar`) | `pcmanfm` |

## 📖 Usage

1.  **Add a Torrent:** Simply send a `.torrent` file or paste a `magnet:` link to the bot.
2.  **Manage:** Use the "List" view to see active downloads. Click on a torrent to pause, resume, or delete it.
3.  **Select Files:** For new torrents, the bot will ask you to select which files to download.
4.  **Open Folder:** If the bot is running on a machine with a GUI (like a Mini-PC), the "Open Folder" button will trigger your local file manager.

## 🏗 Tech Stack

*   **Language:** [Rust](https://www.rust-lang.org/)
*   **Telegram Framework:** [Teloxide](https://github.com/teloxide/teloxide)
*   **Torrent Engine:** [librqbit](https://github.com/ikatson/librqbit)
*   **Database:** [SQLite](https://sqlite.org/) via [sqlx](https://github.com/launchbadge/sqlx)
*   **Concurrency:** [DashMap](https://github.com/xacrimon/dashmap)

## 📜 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---
*Developed for efficient media management on home servers.* ⚓