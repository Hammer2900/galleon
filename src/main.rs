//! torrent-bot — Telegram-бот для управления торрентами
//!
//! Оптимизации относительно v1:
//!   - sqlx::SqlitePool вместо Mutex<rusqlite::Connection>
//!     → параллельные читатели, нет блокировки при конкурентных запросах
//!   - DashMap вместо Mutex<HashMap> для handles
//!     → lock-free чтение live_stats, нет contention на всю карту
//!   - all_live_stats() — все stats за одну итерацию по DashMap
//!     → render_list берёт snapshot сразу, не делает N отдельных lock'ов
//!   - Sessions тоже на DashMap — нет глобального Mutex при каждом апдейте
//!   - progress_loop обновляет только активные экраны, пропускает idle

#![allow(dead_code)]

use std::{
    collections::{HashMap, HashSet},
    path::PathBuf,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Context, Result};
use bytes::Bytes;
use chrono;
use dashmap::DashMap;
use lava_torrent::torrent::v1::Torrent as LavaTorrent;
use librqbit::{
    api::TorrentIdOrHash, AddTorrent, AddTorrentOptions, ManagedTorrent, Session as TorrentSession,
};
use sqlx::{sqlite::SqlitePoolOptions, Row as SqlRow, SqlitePool};
use teloxide::{
    net::Download,
    prelude::*,
    types::{InlineKeyboardButton, InlineKeyboardMarkup, ParseMode},
};
use tracing::{error, info, warn};

// ═══════════════════════════════════════════════════════════════════════
// CONFIG
// ═══════════════════════════════════════════════════════════════════════

#[derive(Clone)]
struct Config {
    bot_token: String,
    allowed_users: Vec<i64>,
    download_dir: PathBuf,
    db_path: String,
    update_interval: Duration,
    magnet_timeout: Duration,
    list_page_size: usize,
    files_page_size: usize,
    file_manager: String, // FILE_MANAGER env, default "pcmanfm"
}

impl Config {
    fn from_env() -> Self {
        Self {
            bot_token: std::env::var("TELEGRAM_BOT_TOKEN").expect("Задайте TELEGRAM_BOT_TOKEN"),
            allowed_users: std::env::var("ALLOWED_USERS")
                .unwrap_or_else(|_| "54349629".into())
                .split(',')
                .filter_map(|s| s.trim().parse().ok())
                .collect(),
            download_dir: PathBuf::from(
                std::env::var("DOWNLOAD_DIR").unwrap_or_else(|_| "./downloads".into()),
            ),
            db_path: std::env::var("DB_PATH").unwrap_or_else(|_| "torrents.db".into()),
            update_interval: Duration::from_secs(3),
            magnet_timeout: Duration::from_secs(90),
            list_page_size: 15,
            files_page_size: 20,
            file_manager: std::env::var("FILE_MANAGER").unwrap_or_else(|_| "pcmanfm".into()),
        }
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// ═══════════════════════════════════════════════════════════════════════
// DATABASE  (sqlx SqlitePool — параллельные читатели, WAL)
// ═══════════════════════════════════════════════════════════════════════

#[derive(Clone)]
struct Db {
    pool: SqlitePool,
}

impl Db {
    async fn new(path: &str) -> Result<Self> {
        // file:path?mode=rwc — создаёт если нет
        let url = format!("sqlite:{}?mode=rwc", path);
        let pool = SqlitePoolOptions::new()
            // WAL позволяет N читателей + 1 писатель одновременно
            .max_connections(8)
            .connect(&url)
            .await
            .context("не удалось открыть БД")?;

        // Основная схема (все CREATE IF NOT EXISTS идемпотентны)
        sqlx::query(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous  = NORMAL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;

            CREATE TABLE IF NOT EXISTS torrents (
                id               INTEGER PRIMARY KEY,
                info_hash        TEXT    UNIQUE NOT NULL,
                name             TEXT,
                size             INTEGER DEFAULT 0,
                status           TEXT    DEFAULT 'active',
                added_at         INTEGER NOT NULL,
                finished_at      INTEGER,
                save_path        TEXT,
                magnet           TEXT,
                error            TEXT,
                torrent_data     BLOB,
                downloaded_bytes INTEGER DEFAULT 0,
                uploaded_bytes   INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS torrent_files (
                id         INTEGER PRIMARY KEY,
                torrent_id INTEGER NOT NULL REFERENCES torrents(id),
                idx        INTEGER NOT NULL,
                path       TEXT    NOT NULL,
                size       INTEGER NOT NULL,
                selected   INTEGER DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS settings (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS traffic_stats (
                day   TEXT NOT NULL,
                kind  TEXT NOT NULL,
                bytes INTEGER DEFAULT 0,
                PRIMARY KEY (day, kind)
            );
            CREATE TABLE IF NOT EXISTS stranger_log (
                day   TEXT    NOT NULL PRIMARY KEY,
                count INTEGER DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_t_hash   ON torrents(info_hash);
            CREATE INDEX IF NOT EXISTS idx_t_status ON torrents(status);
            CREATE INDEX IF NOT EXISTS idx_f_tid    ON torrent_files(torrent_id);
            "#,
        )
        .execute(&pool)
        .await
        .context("не удалось создать схему")?;

        // Миграция: добавляем колонки если их нет (ALTER TABLE не идемпотентен)
        for col_sql in &[
            "ALTER TABLE torrents ADD COLUMN downloaded_bytes INTEGER DEFAULT 0",
            "ALTER TABLE torrents ADD COLUMN uploaded_bytes   INTEGER DEFAULT 0",
        ] {
            sqlx::query(col_sql).execute(&pool).await.ok(); // ошибка = колонка уже есть
        }

        Ok(Self { pool })
    }

    // ── settings ─────────────────────────────────────────────────────────

    async fn get_setting(&self, key: &str, default: &str) -> String {
        sqlx::query("SELECT value FROM settings WHERE key = ?")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()
            .and_then(|r| r.try_get::<String, _>(0).ok())
            .unwrap_or_else(|| default.to_string())
    }

    async fn set_setting(&self, key: &str, value: &str) {
        sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES(?, ?)")
            .bind(key)
            .bind(value)
            .execute(&self.pool)
            .await
            .ok();
    }

    // ── torrents ─────────────────────────────────────────────────────────

    async fn upsert_torrent(
        &self,
        info_hash: &str,
        name: &str,
        magnet: Option<&str>,
        save_path: &str,
        torrent_data: Option<&[u8]>,
    ) -> Result<i64> {
        let now = unix_now();
        sqlx::query(
            "INSERT OR IGNORE INTO torrents
             (info_hash, name, added_at, save_path, magnet, status, torrent_data)
             VALUES (?, ?, ?, ?, ?, 'active', ?)",
        )
        .bind(info_hash)
        .bind(name)
        .bind(now)
        .bind(save_path)
        .bind(magnet)
        .bind(torrent_data)
        .execute(&self.pool)
        .await?;

        let id: i64 = sqlx::query("SELECT id FROM torrents WHERE info_hash = ?")
            .bind(info_hash)
            .fetch_one(&self.pool)
            .await?
            .get(0);
        Ok(id)
    }

    async fn update_meta(&self, info_hash: &str, name: &str, size: i64) {
        sqlx::query("UPDATE torrents SET name = ?, size = ? WHERE info_hash = ?")
            .bind(name)
            .bind(size)
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .ok();
    }

    async fn set_status(&self, info_hash: &str, status: &str) {
        let ts: Option<i64> = (status == "done").then(unix_now);
        sqlx::query("UPDATE torrents SET status = ?, finished_at = ? WHERE info_hash = ?")
            .bind(status)
            .bind(ts)
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .ok();
    }

    async fn set_error(&self, info_hash: &str, err: &str) {
        sqlx::query("UPDATE torrents SET status = 'error', error = ? WHERE info_hash = ?")
            .bind(err)
            .bind(info_hash)
            .execute(&self.pool)
            .await
            .ok();
    }

    async fn get_torrent(&self, info_hash: &str) -> Option<TorrentRow> {
        sqlx::query_as::<_, TorrentRow>(
            "SELECT id, info_hash, name, size, status, added_at,
                    finished_at, save_path, magnet, error
             FROM torrents WHERE info_hash = ?",
        )
        .bind(info_hash)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten()
    }

    async fn list_torrents(&self) -> Vec<TorrentRow> {
        sqlx::query_as::<_, TorrentRow>(
            "SELECT id, info_hash, name, size, status, added_at,
                    finished_at, save_path, magnet, error
             FROM torrents
             ORDER BY COALESCE(finished_at, added_at) DESC",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default()
    }

    async fn get_torrent_data(&self, info_hash: &str) -> Option<Vec<u8>> {
        sqlx::query("SELECT torrent_data FROM torrents WHERE info_hash = ?")
            .bind(info_hash)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()
            .and_then(|r| r.try_get::<Option<Vec<u8>>, _>(0).ok())
            .flatten()
    }

    // ── files ─────────────────────────────────────────────────────────────

    async fn store_files(&self, torrent_id: i64, files: &[FileInfo]) {
        sqlx::query("DELETE FROM torrent_files WHERE torrent_id = ?")
            .bind(torrent_id)
            .execute(&self.pool)
            .await
            .ok();
        for f in files {
            sqlx::query(
                "INSERT INTO torrent_files(torrent_id, idx, path, size, selected)
                 VALUES (?, ?, ?, ?, 0)",
            )
            .bind(torrent_id)
            .bind(f.idx as i64)
            .bind(&f.path)
            .bind(f.size as i64)
            .execute(&self.pool)
            .await
            .ok();
        }
    }

    async fn get_files(&self, torrent_id: i64) -> Vec<DbFile> {
        sqlx::query_as::<_, DbFile>(
            "SELECT id, torrent_id, idx, path, size, selected
             FROM torrent_files WHERE torrent_id = ? ORDER BY idx",
        )
        .bind(torrent_id)
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default()
    }

    async fn set_files_selected(&self, torrent_id: i64, selected: &HashSet<usize>) {
        sqlx::query("UPDATE torrent_files SET selected = 0 WHERE torrent_id = ?")
            .bind(torrent_id)
            .execute(&self.pool)
            .await
            .ok();
        for &idx in selected {
            sqlx::query(
                "UPDATE torrent_files SET selected = 1
                 WHERE torrent_id = ? AND idx = ?",
            )
            .bind(torrent_id)
            .bind(idx as i64)
            .execute(&self.pool)
            .await
            .ok();
        }
    }

    async fn count_files(&self, torrent_id: i64) -> i64 {
        sqlx::query("SELECT COUNT(*) FROM torrent_files WHERE torrent_id = ?")
            .bind(torrent_id)
            .fetch_one(&self.pool)
            .await
            .map(|r| r.get::<i64, _>(0))
            .unwrap_or(0)
    }

    // ── traffic stats ─────────────────────────────────────────────────────

    /// Добавляет bytes к счётчику дня (kind = "dl" или "ul")
    async fn add_traffic(&self, kind: &str, bytes: i64) {
        if bytes <= 0 {
            return;
        }
        let day = chrono::Utc::now().format("%Y-%m-%d").to_string();
        sqlx::query(
            "INSERT INTO traffic_stats(day, kind, bytes) VALUES(?, ?, ?)
             ON CONFLICT(day, kind) DO UPDATE SET bytes = bytes + excluded.bytes",
        )
        .bind(&day)
        .bind(kind)
        .bind(bytes)
        .execute(&self.pool)
        .await
        .ok();
    }

    /// Суммирует трафик за последние N дней (kind = "dl"/"ul")
    async fn sum_traffic(&self, kind: &str, days: i64) -> i64 {
        let since = (chrono::Utc::now() - chrono::Duration::days(days))
            .format("%Y-%m-%d")
            .to_string();
        sqlx::query(
            "SELECT COALESCE(SUM(bytes),0) FROM traffic_stats
             WHERE kind = ? AND day >= ?",
        )
        .bind(kind)
        .bind(since)
        .fetch_one(&self.pool)
        .await
        .map(|r| r.get::<i64, _>(0))
        .unwrap_or(0)
    }

    // ── stranger log ──────────────────────────────────────────────────────

    async fn inc_stranger(&self) {
        let day = chrono::Utc::now().format("%Y-%m-%d").to_string();
        sqlx::query(
            "INSERT INTO stranger_log(day, count) VALUES(?, 1)
             ON CONFLICT(day) DO UPDATE SET count = count + 1",
        )
        .bind(&day)
        .execute(&self.pool)
        .await
        .ok();
    }

    /// Возвращает Vec<(day, count)> за последние N дней, новые первые
    async fn stranger_stats(&self, days: i64) -> Vec<(String, i64)> {
        let since = (chrono::Utc::now() - chrono::Duration::days(days))
            .format("%Y-%m-%d")
            .to_string();
        sqlx::query("SELECT day, count FROM stranger_log WHERE day >= ? ORDER BY day DESC")
            .bind(since)
            .fetch_all(&self.pool)
            .await
            .unwrap_or_default()
            .into_iter()
            .map(|r| (r.get::<String, _>(0), r.get::<i64, _>(1)))
            .collect()
    }

    // ── torrent traffic ───────────────────────────────────────────────────

    async fn update_torrent_traffic(&self, info_hash: &str, dl: i64, ul: i64) {
        if dl <= 0 && ul <= 0 {
            return;
        }
        sqlx::query(
            "UPDATE torrents SET
               downloaded_bytes = downloaded_bytes + ?,
               uploaded_bytes   = uploaded_bytes   + ?
             WHERE info_hash = ?",
        )
        .bind(dl)
        .bind(ul)
        .bind(info_hash)
        .execute(&self.pool)
        .await
        .ok();
    }

    async fn get_torrent_traffic(&self, info_hash: &str) -> (i64, i64) {
        sqlx::query("SELECT downloaded_bytes, uploaded_bytes FROM torrents WHERE info_hash = ?")
            .bind(info_hash)
            .fetch_optional(&self.pool)
            .await
            .ok()
            .flatten()
            .map(|r| (r.get::<i64, _>(0), r.get::<i64, _>(1)))
            .unwrap_or((0, 0))
    }

    // ── torrent stats summary ─────────────────────────────────────────────

    async fn torrent_counts(&self) -> (i64, i64, i64) {
        // returns (done, active, error)
        let rows = sqlx::query(
            "SELECT status, COUNT(*) FROM torrents WHERE status != 'removed' GROUP BY status",
        )
        .fetch_all(&self.pool)
        .await
        .unwrap_or_default();
        let (mut done, mut active, mut error) = (0i64, 0i64, 0i64);
        for r in rows {
            let status: String = r.get(0);
            let cnt: i64 = r.get(1);
            match status.as_str() {
                "done" => done = cnt,
                "active" => active = cnt,
                "error" => error = cnt,
                _ => {}
            }
        }
        (done, active, error)
    }

    async fn clear_removed(&self) {
        sqlx::query(
            "DELETE FROM torrent_files WHERE torrent_id IN
             (SELECT id FROM torrents WHERE status = 'removed')",
        )
        .execute(&self.pool)
        .await
        .ok();
        sqlx::query("DELETE FROM torrents WHERE status = 'removed'")
            .execute(&self.pool)
            .await
            .ok();
    }
}

// ── Row types ──────────────────────────────────────────────────────────────

#[derive(Clone, Debug, sqlx::FromRow)]
struct TorrentRow {
    id: i64,
    info_hash: String,
    name: Option<String>,
    size: i64,
    status: String,
    added_at: i64,
    finished_at: Option<i64>,
    save_path: Option<String>,
    magnet: Option<String>,
    error: Option<String>,
}

#[derive(Clone, Debug, sqlx::FromRow)]
struct DbFile {
    id: i64,
    torrent_id: i64,
    #[sqlx(rename = "idx")]
    idx: i64, // sqlx читает как i64, преобразуем в usize при использовании
    path: String,
    size: i64,
    selected: i64, // 0/1
}

impl DbFile {
    fn idx_usize(&self) -> usize {
        self.idx as usize
    }
    fn size_u64(&self) -> u64 {
        self.size as u64
    }
    fn is_selected(&self) -> bool {
        self.selected != 0
    }
}

#[derive(Clone, Debug)]
struct FileInfo {
    idx: usize,
    path: String,
    size: u64,
}

// ═══════════════════════════════════════════════════════════════════════
// ENGINE  (DashMap — lock-free чтение stats)
// ═══════════════════════════════════════════════════════════════════════

#[derive(Clone, Debug)]
struct LiveStats {
    progress: f64,
    dl_rate: f64,
    ul_rate: f64,
    peers: u32,
    eta_secs: i64,
    paused: bool,
    is_seed: bool,
    has_meta: bool,
    state_str: String,
}

type ManagedTorrentHandle = Arc<ManagedTorrent>;
// DashMap: sharded RwLock внутри — чтение не блокирует другие чтения
type HandleMap = Arc<DashMap<String, ManagedTorrentHandle>>;

struct Engine {
    session: Arc<TorrentSession>,
    handles: HandleMap,
    db: Db,
    cfg: Arc<Config>,
}

fn ih_from_handle(h: &ManagedTorrent) -> String {
    hex::encode(h.info_hash().0)
}

impl Engine {
    async fn new(db: Db, cfg: Arc<Config>) -> Result<Arc<Self>> {
        std::fs::create_dir_all(&cfg.download_dir).context("не удалось создать download_dir")?;
        let session = TorrentSession::new(cfg.download_dir.clone())
            .await
            .context("не удалось создать librqbit-сессию")?;
        let engine = Arc::new(Self {
            session,
            handles: Arc::new(DashMap::new()),
            db,
            cfg,
        });
        engine.restore_from_db().await;
        Ok(engine)
    }

    // ── добавление ───────────────────────────────────────────────────────

    pub async fn add_magnet(&self, magnet: &str) -> Result<String> {
        let handle: ManagedTorrentHandle = self
            .session
            .add_torrent(
                AddTorrent::from_url(magnet),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await
            .context("ошибка add_torrent (magnet)")?
            .into_handle()
            .ok_or_else(|| anyhow!("ListOnly"))?;
        let ih = ih_from_handle(&handle);
        self.db
            .upsert_torrent(
                &ih,
                &magnet[..magnet.len().min(60)],
                Some(magnet),
                self.cfg.download_dir.to_str().unwrap_or("."),
                None,
            )
            .await?;
        self.handles.insert(ih.clone(), handle);
        Ok(ih)
    }

    pub async fn add_torrent_bytes(&self, data: &[u8]) -> Result<String> {
        let lava = LavaTorrent::read_from_bytes(data).context("не удалось разобрать .torrent")?;
        let name = lava.name.clone();
        let total_size: i64 = if lava.length > 0 {
            lava.length
        } else {
            lava.files
                .as_ref()
                .map(|fs| fs.iter().map(|f| f.length).sum())
                .unwrap_or(0)
        };
        let files: Vec<FileInfo> = if let Some(fs) = &lava.files {
            fs.iter()
                .enumerate()
                .map(|(i, f)| FileInfo {
                    idx: i,
                    path: f.path.to_string_lossy().to_string(),
                    size: f.length as u64,
                })
                .collect()
        } else {
            vec![FileInfo {
                idx: 0,
                path: name.clone(),
                size: total_size as u64,
            }]
        };

        let handle: ManagedTorrentHandle = self
            .session
            .add_torrent(
                AddTorrent::from_bytes(Bytes::copy_from_slice(data)),
                Some(AddTorrentOptions {
                    paused: true,
                    ..Default::default()
                }),
            )
            .await
            .context("ошибка add_torrent (bytes)")?
            .into_handle()
            .ok_or_else(|| anyhow!("ListOnly"))?;

        let ih = ih_from_handle(&handle);
        let db_id = self
            .db
            .upsert_torrent(
                &ih,
                &name,
                None,
                self.cfg.download_dir.to_str().unwrap_or("."),
                Some(data),
            )
            .await?;
        self.db.update_meta(&ih, &name, total_size).await;
        self.db.store_files(db_id, &files).await;
        self.handles.insert(ih.clone(), handle);
        Ok(ih)
    }

    // ── stats ─────────────────────────────────────────────────────────────

    /// Один торрент. DashMap::get — sharded read lock, не блокирует другие.
    pub fn live_stats(&self, ih: &str) -> Option<LiveStats> {
        let handle = self.handles.get(ih)?;
        Self::stats_from_handle(&handle)
    }

    /// Все торренты за одну итерацию — для render_list.
    /// Возвращает HashMap<info_hash, LiveStats> без N отдельных lock'ов.
    pub fn all_live_stats(&self) -> HashMap<String, LiveStats> {
        self.handles
            .iter()
            .filter_map(|e| Self::stats_from_handle(e.value()).map(|s| (e.key().clone(), s)))
            .collect()
    }

    fn stats_from_handle(handle: &ManagedTorrent) -> Option<LiveStats> {
        let st = handle.stats();
        let (dl, ul, peers) = st
            .live
            .as_ref()
            .map(|live| {
                let dl = live.download_speed.mbps * 125_000.0;
                let ul = live.upload_speed.mbps * 125_000.0;
                let peers = live.snapshot.peer_stats.live as u32;
                (dl, ul, peers)
            })
            .unwrap_or((0.0, 0.0, 0));

        let progress = if st.total_bytes > 0 {
            st.progress_bytes as f64 / st.total_bytes as f64
        } else {
            0.0
        };

        let eta_secs = if dl > 512.0 && st.total_bytes > st.progress_bytes {
            ((st.total_bytes - st.progress_bytes) as f64 / dl) as i64
        } else {
            -1
        };

        Some(LiveStats {
            progress,
            dl_rate: dl,
            ul_rate: ul,
            peers,
            eta_secs,
            paused: handle.is_paused(),
            is_seed: progress >= 1.0,
            has_meta: st.total_bytes > 0,
            state_str: format!("{:?}", st.state),
        })
    }

    // ── управление ───────────────────────────────────────────────────────

    pub async fn pause(&self, ih: &str) {
        if let Some(h) = self.handles.get(ih) {
            self.session.pause(&*h).await.ok();
        }
    }

    pub async fn resume(&self, ih: &str) {
        if let Some(h) = self.handles.get(ih) {
            self.session.unpause(&*h).await.ok();
        }
    }

    pub async fn apply_file_selection(&self, ih: &str, selected: &HashSet<usize>) -> Result<()> {
        let row = self
            .db
            .get_torrent(ih)
            .await
            .ok_or_else(|| anyhow!("торрент не найден в БД"))?;
        self.db.set_files_selected(row.id, selected).await;
        if let Some(h) = self.handles.get(ih) {
            self.session
                .update_only_files(&*h, selected)
                .await
                .context("ошибка update_only_files")?;
            self.session.unpause(&*h).await.ok();
        }
        self.db.set_status(ih, "active").await;
        Ok(())
    }

    pub async fn remove(&self, ih: &str, delete_files: bool) {
        self.handles.remove(ih);
        if let Ok(id) = TorrentIdOrHash::parse(ih) {
            self.session.delete(id, delete_files).await.ok();
        }
    }

    // ── восстановление ───────────────────────────────────────────────────

    async fn restore_from_db(&self) {
        let rows: Vec<_> = self
            .db
            .list_torrents()
            .await
            .into_iter()
            .filter(|r| r.status == "active")
            .collect();

        for row in rows {
            let files = self.db.get_files(row.id).await;
            let selected: Vec<usize> = files
                .iter()
                .filter(|f| f.is_selected())
                .map(|f| f.idx_usize())
                .collect();

            let source = if let Some(ref m) = row.magnet {
                Some(AddTorrent::from_url(m.as_str()))
            } else {
                self.db
                    .get_torrent_data(&row.info_hash)
                    .await
                    .map(|d| AddTorrent::from_bytes(Bytes::from(d)))
            };

            let Some(source) = source else {
                warn!("Пропускаем {}: нет источника", &row.info_hash[..12]);
                continue;
            };

            match self
                .session
                .add_torrent(
                    source,
                    Some(AddTorrentOptions {
                        only_files: if selected.is_empty() {
                            None
                        } else {
                            Some(selected)
                        },
                        paused: false,
                        overwrite: true,
                        ..Default::default()
                    }),
                )
                .await
            {
                Ok(resp) => {
                    if let Some(h) = resp.into_handle() {
                        let ih = ih_from_handle(&h);
                        info!("Восстановлен: {}", &ih[..12.min(ih.len())]);
                        self.handles.insert(ih, h);
                    }
                }
                Err(e) => error!("Ошибка восстановления {}: {}", &row.info_hash[..12], e),
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════
// FORMATTER
// ═══════════════════════════════════════════════════════════════════════

fn fmt_size(b: u64) -> String {
    let mut v = b as f64;
    for u in &["B", "KB", "MB", "GB", "TB"] {
        if v < 1024.0 {
            return format!("{:.1}{}", v, u);
        }
        v /= 1024.0;
    }
    format!("{:.1}PB", v)
}
fn fmt_speed(bps: f64) -> String {
    format!("{}/s", fmt_size(bps as u64))
}
fn fmt_eta(secs: i64) -> String {
    if secs < 0 {
        return "∞".into();
    }
    let s = secs as u64;
    if s >= 3600 {
        format!("{}h{}m", s / 3600, s % 3600 / 60)
    } else if s >= 60 {
        format!("{}m{}s", s / 60, s % 60)
    } else {
        format!("{}s", s)
    }
}
fn fmt_bar(p: f64, w: usize) -> String {
    let n = (p * w as f64).round() as usize;
    let n = n.min(w);
    "█".repeat(n) + &"░".repeat(w - n)
}
fn fmt_progress(st: &LiveStats) -> String {
    format!(
        "{} {:.1}%\n↓{}  ↑{}  ETA:{}  Peers:{}",
        fmt_bar(st.progress, 12),
        st.progress * 100.0,
        fmt_speed(st.dl_rate),
        fmt_speed(st.ul_rate),
        fmt_eta(st.eta_secs),
        st.peers,
    )
}
fn torrent_icon<'a>(live: Option<&LiveStats>, status: &str) -> &'a str {
    match status {
        "done" => "✅",
        "error" => "❌",
        "removed" => "🗑",
        _ => match live {
            None => "❓",
            Some(s) if s.paused => "⏸",
            Some(s) if s.is_seed => "🌱",
            _ => "▶️",
        },
    }
}
/// Экранирование спецсимволов MarkdownV2
fn md(s: &str) -> String {
    s.chars()
        .flat_map(|c| {
            if r"_*[]()~`>#+-=|{}.!\".contains(c) {
                vec!['\\', c]
            } else {
                vec![c]
            }
        })
        .collect()
}

// ═══════════════════════════════════════════════════════════════════════
// KEYBOARD
// ═══════════════════════════════════════════════════════════════════════

type Row = Vec<InlineKeyboardButton>;
fn btn(t: impl Into<String>, d: impl Into<String>) -> InlineKeyboardButton {
    InlineKeyboardButton::callback(t.into(), d.into())
}
fn kb(rows: Vec<Row>) -> InlineKeyboardMarkup {
    InlineKeyboardMarkup::new(rows)
}
fn back_kb() -> InlineKeyboardMarkup {
    kb(vec![vec![btn("◀️ Список", "list")]])
}
fn cancel_kb() -> InlineKeyboardMarkup {
    kb(vec![vec![btn("◀️ Отмена", "list")]])
}

// ═══════════════════════════════════════════════════════════════════════
// SESSION  (DashMap — нет глобального Mutex при каждом апдейте)
// ═══════════════════════════════════════════════════════════════════════

#[derive(Clone, Default, PartialEq)]
enum Screen {
    #[default]
    List,
    Torrent,
    Files,
    Add,
    Settings,
    DelConfirm,
    MagnetWait,
}
impl Screen {
    fn no_auto_update(&self) -> bool {
        matches!(
            self,
            Screen::DelConfirm
                | Screen::Files
                | Screen::Add
                | Screen::Settings
                | Screen::MagnetWait
        )
    }
}

#[derive(Clone, Default)]
struct UserState {
    screen: Screen,
    current_hash: Option<String>,
    pinned_hash: Option<String>,
    msg_id: Option<i32>,
    selected: HashSet<usize>,
    files_ih: Option<String>,
    file_page: usize,
    list_page: usize,
    magnet_added: Option<Instant>,
}

// DashMap<uid, UserState> — sharded RwLock, нет одного глобального Mutex
type Sessions = Arc<DashMap<i64, UserState>>;

fn get_sess(sessions: &Sessions, uid: i64) -> UserState {
    sessions.entry(uid).or_default().clone()
}
fn put_sess(sessions: &Sessions, uid: i64, s: UserState) {
    sessions.insert(uid, s);
}

// ═══════════════════════════════════════════════════════════════════════
// APP STATE
// ═══════════════════════════════════════════════════════════════════════

#[derive(Clone)]
struct AppState {
    engine: Arc<Engine>,
    db: Db,
    sessions: Sessions,
    cfg: Arc<Config>,
}
impl AppState {
    fn allowed(&self, uid: i64) -> bool {
        self.cfg.allowed_users.contains(&uid)
    }
}

// ═══════════════════════════════════════════════════════════════════════
// SEND / EDIT
// ═══════════════════════════════════════════════════════════════════════

async fn send_or_edit(
    bot: &Bot,
    uid: i64,
    sess: &mut UserState,
    text: &str,
    reply: InlineKeyboardMarkup,
) {
    let chat = ChatId(uid);
    if let Some(mid) = sess.msg_id {
        use teloxide::types::MessageId;
        match bot
            .edit_message_text(chat, MessageId(mid), text)
            .parse_mode(ParseMode::MarkdownV2)
            .reply_markup(reply.clone())
            .await
        {
            Ok(_) => return,
            Err(e) if e.to_string().contains("not modified") => return,
            Err(_) => sess.msg_id = None,
        }
    }
    match bot
        .send_message(chat, text)
        .parse_mode(ParseMode::MarkdownV2)
        .reply_markup(reply)
        .await
    {
        Ok(m) => sess.msg_id = Some(m.id.0),
        Err(e) => error!("send_message uid={}: {}", uid, e),
    }
}

// ═══════════════════════════════════════════════════════════════════════
// RENDER
// ═══════════════════════════════════════════════════════════════════════

async fn render_list(app: &AppState, bot: &Bot, uid: i64) {
    let mut sess = get_sess(&app.sessions, uid);
    let mut lines: Vec<String> = Vec::new();
    let mut rows: Vec<Row> = Vec::new();

    // Берём snapshot всех stats сразу — одна итерация по DashMap
    let all_stats = app.engine.all_live_stats();

    // Закреплённый торрент
    if let Some(ref ph) = sess.pinned_hash.clone() {
        if let Some(pr) = app.db.get_torrent(ph).await {
            let pst = all_stats.get(ph);
            let icon = torrent_icon(pst, &pr.status);
            let name = pr.name.as_deref().unwrap_or(ph);
            lines.push(format!("📌 *{}*", md(&name[..name.len().min(30)])));
            if let Some(s) = pst {
                if !s.is_seed && !s.paused {
                    lines.push(md(&fmt_progress(s)));
                } else {
                    lines.push(format!(
                        "{} {} \\| {}",
                        icon,
                        md(&pr.status),
                        md(&fmt_size(pr.size as u64))
                    ));
                }
            } else {
                lines.push(format!(
                    "{} {} \\| {}",
                    icon,
                    md(&pr.status),
                    md(&fmt_size(pr.size as u64))
                ));
            }
            lines.push(String::new());
            rows.push(vec![btn(
                "📌 Открыть закреплённый",
                format!("torrent:{}", ph),
            )]);
            rows.push(vec![btn("📌 Открепить", "unpin")]);
            lines.push("─────────────────────".into());
        }
    }

    let all = app.db.list_torrents().await;
    let total = all.len();
    let ps = app.cfg.list_page_size;
    let pages = ((total + ps - 1) / ps).max(1);
    sess.list_page = sess.list_page.min(pages - 1);
    let page_rows = &all[sess.list_page * ps..((sess.list_page + 1) * ps).min(total)];

    if all.is_empty() {
        lines.push("*Нет торрентов*\n_Отправьте \\.torrent файл или magnet\\-ссылку_".into());
    } else {
        lines.push(format!("*📋 Торренты \\({}\\):*", total));
        for r in page_rows {
            // Данные уже в all_stats — никаких дополнительных lock'ов
            let st = all_stats.get(r.info_hash.as_str());
            let icon = torrent_icon(st, &r.status);
            let name = r.name.as_deref().unwrap_or(&r.info_hash);
            let name = &name[..name.len().min(26)];
            let pct = st
                .filter(|s| !s.is_seed && r.status == "active")
                .map(|s| format!(" {:.0}%", s.progress * 100.0))
                .unwrap_or_default();
            rows.push(vec![btn(
                format!("{} {}{}", icon, name, pct),
                format!("torrent:{}", r.info_hash),
            )]);
        }
    }

    if pages > 1 {
        let mut nav: Row = Vec::new();
        if sess.list_page > 0 {
            nav.push(btn(
                format!("◀ {}", sess.list_page),
                format!("lpage:{}", sess.list_page - 1),
            ));
        }
        nav.push(btn(format!("{}/{}", sess.list_page + 1, pages), "noop"));
        if sess.list_page + 1 < pages {
            nav.push(btn(
                format!("{} ▶", sess.list_page + 2),
                format!("lpage:{}", sess.list_page + 1),
            ));
        }
        rows.push(nav);
    }
    rows.push(vec![
        btn("➕ Добавить", "add"),
        btn("⚙️ Настройки", "settings"),
    ]);

    let text = if lines.is_empty() {
        "*Список торрентов*".into()
    } else {
        lines.join("\n")
    };
    send_or_edit(bot, uid, &mut sess, &text, kb(rows)).await;
    put_sess(&app.sessions, uid, sess);
}

async fn render_torrent(app: &AppState, bot: &Bot, uid: i64, ih: &str) {
    let mut sess = get_sess(&app.sessions, uid);
    let row = match app.db.get_torrent(ih).await {
        Some(r) => r,
        None => {
            return render_list(app, bot, uid).await;
        }
    };
    let st = app.engine.live_stats(ih);
    let icon = torrent_icon(st.as_ref(), &row.status);
    let name = row.name.as_deref().unwrap_or(ih);
    let size_str = fmt_size(row.size as u64);
    let pin_btn = if sess.pinned_hash.as_deref() == Some(ih) {
        btn("📌 Открепить", "unpin")
    } else {
        btn("📌 Закрепить", format!("pin:{}", ih))
    };

    let (text, reply) = if let Some(ref s) = st {
        let pause_btn = if s.paused {
            btn("▶️ Resume", format!("resume:{}", ih))
        } else {
            btn("⏸ Pause", format!("pause:{}", ih))
        };
        let (tdl, tul) = app.db.get_torrent_traffic(ih).await;
        let txt = format!(
            "{} *{}*\nРазмер: {}\n{}\nСостояние: `{}`\n📥 `{}` \\| 📤 `{}`",
            icon,
            md(name),
            md(&size_str),
            md(&fmt_progress(s)),
            md(&s.state_str),
            md(&fmt_size(tdl as u64)),
            md(&fmt_size(tul as u64)),
        );
        let kb_ = kb(vec![
            vec![pause_btn, btn("🗑 Удалить", format!("del_confirm:{}", ih))],
            vec![btn("📁 Выбрать файлы", format!("files:{}", ih)), pin_btn],
            vec![btn("📂 Открыть папку", format!("open_folder:{}", ih))],
            vec![btn("◀️ Список", "list")],
        ]);
        (txt, kb_)
    } else {
        let (tdl, tul) = app.db.get_torrent_traffic(ih).await;
        let txt = format!(
            "{} *{}*\nРазмер: {}\nСтатус: `{}`\n📥 `{}` \\| 📤 `{}`",
            icon,
            md(name),
            md(&size_str),
            md(&row.status),
            md(&fmt_size(tdl as u64)),
            md(&fmt_size(tul as u64)),
        );
        let kb_ = kb(vec![
            vec![
                btn("🔄 Докачать", format!("files:{}", ih)),
                btn("🗑 Удалить", format!("del_confirm:{}", ih)),
            ],
            vec![pin_btn],
            vec![btn("📂 Открыть папку", format!("open_folder:{}", ih))],
            vec![btn("◀️ Список", "list")],
        ]);
        (txt, kb_)
    };
    send_or_edit(bot, uid, &mut sess, &text, reply).await;
    put_sess(&app.sessions, uid, sess);
}

async fn render_files(app: &AppState, bot: &Bot, uid: i64, ih: &str, page: usize) {
    let mut sess = get_sess(&app.sessions, uid);
    let row = match app.db.get_torrent(ih).await {
        Some(r) => r,
        None => {
            return render_list(app, bot, uid).await;
        }
    };
    if sess.files_ih.as_deref() != Some(ih) {
        sess.selected = HashSet::new();
        sess.files_ih = Some(ih.to_string());
        sess.file_page = 0;
    }
    let files = app.db.get_files(row.id).await;
    if sess.selected.is_empty() && files.iter().any(|f| f.is_selected()) {
        sess.selected = files
            .iter()
            .filter(|f| f.is_selected())
            .map(|f| f.idx_usize())
            .collect();
    }
    let total = files.len();
    let ps = app.cfg.files_page_size;
    let pages = ((total + ps - 1) / ps).max(1);
    let page = page.min(pages - 1);
    sess.file_page = page;
    let slice = &files[page * ps..((page + 1) * ps).min(total)];

    let mut lines = vec![format!(
        "*📁 Файлы \\— {}*  \\(стр\\. {}/{}\\)\nВыберите что скачивать:\n",
        md(&ih[..12.min(ih.len())]),
        page + 1,
        pages,
    )];
    let mut rows: Vec<Row> = Vec::new();

    for f in slice {
        let idx = f.idx_usize();
        let mark = if sess.selected.contains(&idx) {
            "☑️"
        } else {
            "⬜️"
        };
        let fname = std::path::Path::new(&f.path)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| f.path.clone());
        lines.push(format!(
            "{} `{}` \\({}\\)",
            mark,
            md(&fname[..fname.len().min(32)]),
            md(&fmt_size(f.size_u64())),
        ));
        rows.push(vec![btn(
            format!("{} {}", mark, &fname[..fname.len().min(22)]),
            format!("ftoggle:{}:{}", ih, idx),
        )]);
    }

    if pages > 1 {
        let mut nav: Row = Vec::new();
        if page > 0 {
            nav.push(btn(
                format!("◀ стр.{}", page),
                format!("fpage:{}:{}", ih, page - 1),
            ));
        }
        if page + 1 < pages {
            nav.push(btn(
                format!("стр.{} ▶", page + 2),
                format!("fpage:{}:{}", ih, page + 1),
            ));
        }
        if !nav.is_empty() {
            rows.push(nav);
        }
    }

    let all_idx: HashSet<usize> = files.iter().map(|f| f.idx_usize()).collect();
    let all_sel = sess.selected == all_idx;
    rows.push(vec![btn(
        if all_sel {
            "☑️ Снять всё"
        } else {
            "☑️ Выбрать ВСЕ"
        },
        format!("fall:{}", ih),
    )]);
    rows.push(vec![
        btn("✅ Apply & Start", format!("fapply:{}", ih)),
        btn("◀️ Назад", format!("torrent:{}", ih)),
    ]);

    send_or_edit(bot, uid, &mut sess, &lines.join("\n"), kb(rows)).await;
    put_sess(&app.sessions, uid, sess);
}

async fn render_stats(app: &AppState, bot: &Bot, uid: i64) {
    let mut sess = get_sess(&app.sessions, uid);

    let (done, active, error) = app.db.torrent_counts().await;
    let total = done + active + error;

    let dl_day = app.db.sum_traffic("dl", 1).await;
    let dl_week = app.db.sum_traffic("dl", 7).await;
    let dl_month = app.db.sum_traffic("dl", 30).await;
    let ul_day = app.db.sum_traffic("ul", 1).await;
    let ul_week = app.db.sum_traffic("ul", 7).await;
    let ul_month = app.db.sum_traffic("ul", 30).await;

    let strangers = app.db.stranger_stats(30).await;
    let stranger_lines: Vec<String> = strangers
        .iter()
        .take(7)
        .map(|(day, cnt)| format!("  `{}` — {} запр\\.", md(day), cnt))
        .collect();
    let stranger_total: i64 = strangers.iter().map(|(_, c)| c).sum();

    let stranger_block = if stranger_lines.is_empty() {
        "  _нет запросов_".to_string()
    } else {
        stranger_lines.join("\n")
    };
    let text = format!(
            "*📊 Статистика*\n\n         *Торренты \\({}\\):*\n         ✅ Завершено:  `{}`\n         ▶️ Активных:   `{}`\n         ❌ С ошибкой:  `{}`\n\n         *📥 Скачано:*\n         За день:   `{}`\n         За неделю: `{}`\n         За месяц:  `{}`\n\n         *📤 Отдано:*\n         За день:   `{}`\n         За неделю: `{}`\n         За месяц:  `{}`\n\n         *🚫 Чужие запросы \\(30 дней\\) \\— {} всего:*\n         {}",
            total, done, active, error,
        md(&fmt_size(dl_day   as u64)),
        md(&fmt_size(dl_week  as u64)),
        md(&fmt_size(dl_month as u64)),
        md(&fmt_size(ul_day   as u64)),
        md(&fmt_size(ul_week  as u64)),
        md(&fmt_size(ul_month as u64)),
        stranger_total,
        stranger_block,
    );

    let reply = kb(vec![
        vec![btn("🗑 Очистить удалённые", "stats_clear_removed")],
        vec![btn("◀️ Назад", "settings")],
    ]);
    send_or_edit(bot, uid, &mut sess, &text, reply).await;
    put_sess(&app.sessions, uid, sess);
}

async fn render_settings(app: &AppState, bot: &Bot, uid: i64) {
    let mut sess = get_sess(&app.sessions, uid);
    let dl: u64 = app
        .db
        .get_setting("dl_limit", "0")
        .await
        .parse()
        .unwrap_or(0);
    let ul: u64 = app
        .db
        .get_setting("ul_limit", "0")
        .await
        .parse()
        .unwrap_or(0);
    let text = format!(
        "*⚙️ Настройки скорости*\n\nDownload: `{}`\nUpload:   `{}`\n\n_Выберите лимит:_",
        if dl == 0 {
            "unlimited".into()
        } else {
            md(&fmt_speed(dl as f64))
        },
        if ul == 0 {
            "unlimited".into()
        } else {
            md(&fmt_speed(ul as f64))
        },
    );
    let reply = kb(vec![
        vec![
            btn("DL: ∞", "set_dl:0"),
            btn("DL: 512K", "set_dl:524288"),
            btn("DL: 1M", "set_dl:1048576"),
            btn("DL: 5M", "set_dl:5242880"),
        ],
        vec![
            btn("UL: ∞", "set_ul:0"),
            btn("UL: 64K", "set_ul:65536"),
            btn("UL: 256K", "set_ul:262144"),
            btn("UL: 1M", "set_ul:1048576"),
        ],
        vec![btn("📊 Статистика", "stats")],
        vec![btn("◀️ Назад", "list")],
    ]);
    send_or_edit(bot, uid, &mut sess, &text, reply).await;
    put_sess(&app.sessions, uid, sess);
}

// ═══════════════════════════════════════════════════════════════════════
// HANDLERS
// ═══════════════════════════════════════════════════════════════════════

type Hr = Result<(), Box<dyn std::error::Error + Send + Sync>>;

async fn on_start(bot: Bot, msg: Message, app: AppState) -> Hr {
    let uid = msg.chat.id.0;
    if !app.allowed(uid) {
        warn!(uid = uid, "stranger /start");
        app.db.inc_stranger().await;
        return Ok(());
    }
    let mut s = get_sess(&app.sessions, uid);
    s.screen = Screen::List;
    put_sess(&app.sessions, uid, s);
    render_list(&app, &bot, uid).await;
    Ok(())
}

async fn on_document(bot: Bot, msg: Message, app: AppState) -> Hr {
    let uid = msg.chat.id.0;
    if !app.allowed(uid) {
        warn!(uid = uid, "stranger document");
        app.db.inc_stranger().await;
        return Ok(());
    }
    let doc = match msg.document() {
        Some(d)
            if d.file_name
                .as_deref()
                .map(|n| n.ends_with(".torrent"))
                .unwrap_or(false) =>
        {
            d
        }
        _ => return Ok(()),
    };
    let mut buf = Vec::new();
    let file = bot.get_file(&doc.file.id).await?;
    bot.download_file(&file.path, &mut buf).await?;

    let mut s = get_sess(&app.sessions, uid);
    match app.engine.add_torrent_bytes(&buf).await {
        Ok(ih) => {
            s.screen = Screen::Files;
            s.current_hash = Some(ih.clone());
            s.files_ih = Some(ih.clone());
            s.selected = HashSet::new();
            s.file_page = 0;
            put_sess(&app.sessions, uid, s);
            render_files(&app, &bot, uid, &ih, 0).await;
        }
        Err(e) => {
            let estr = e.to_string();
            send_or_edit(
                &bot,
                uid,
                &mut s,
                &format!(
                    "❌ *Ошибка добавления*\n`{}`",
                    md(&estr[..estr.len().min(80)])
                ),
                back_kb(),
            )
            .await;
            put_sess(&app.sessions, uid, s);
        }
    }
    Ok(())
}

async fn on_text(bot: Bot, msg: Message, app: AppState) -> Hr {
    let uid = msg.chat.id.0;
    if !app.allowed(uid) {
        warn!(uid = uid, "stranger text");
        app.db.inc_stranger().await;
        return Ok(());
    }
    let text = msg.text().unwrap_or("").trim().to_string();

    if text.starts_with("magnet:") {
        let ih = app.engine.add_magnet(&text).await?;
        let mut s = get_sess(&app.sessions, uid);
        s.screen = Screen::MagnetWait;
        s.current_hash = Some(ih);
        s.magnet_added = Some(Instant::now());
        send_or_edit(
            &bot,
            uid,
            &mut s,
            "⏳ *Получение метаданных по Magnet\\.\\.\\.* \n_Пожалуйста, подождите_",
            cancel_kb(),
        )
        .await;
        put_sess(&app.sessions, uid, s);
    } else if text.starts_with("http://") || text.starts_with("https://") {
        let mut s = get_sess(&app.sessions, uid);
        match reqwest::get(&text).await {
            Ok(r) if r.status().is_success() => {
                let bytes = r.bytes().await?.to_vec();
                match app.engine.add_torrent_bytes(&bytes).await {
                    Ok(ih) => {
                        s.screen = Screen::Files;
                        s.current_hash = Some(ih.clone());
                        s.files_ih = Some(ih.clone());
                        s.selected = HashSet::new();
                        s.file_page = 0;
                        put_sess(&app.sessions, uid, s);
                        render_files(&app, &bot, uid, &ih, 0).await;
                    }
                    Err(e) => {
                        let estr = e.to_string();
                        send_or_edit(
                            &bot,
                            uid,
                            &mut s,
                            &format!("❌ *Ошибка*\n`{}`", md(&estr[..estr.len().min(80)])),
                            back_kb(),
                        )
                        .await;
                        put_sess(&app.sessions, uid, s);
                    }
                }
            }
            _ => {
                send_or_edit(
                    &bot,
                    uid,
                    &mut s,
                    "❌ *Не удалось скачать \\.torrent по ссылке*",
                    back_kb(),
                )
                .await;
                put_sess(&app.sessions, uid, s);
            }
        }
    }
    Ok(())
}

async fn on_callback(bot: Bot, cb: CallbackQuery, app: AppState) -> Hr {
    let uid = cb.from.id.0 as i64;
    if !app.allowed(uid) {
        warn!(uid = uid, "stranger callback");
        app.db.inc_stranger().await;
        bot.answer_callback_query(&cb.id).await.ok();
        return Ok(());
    }
    bot.answer_callback_query(&cb.id).await.ok();
    let data = cb.data.as_deref().unwrap_or("");
    let mut s = get_sess(&app.sessions, uid);

    match data {
        "list" => {
            s.screen = Screen::List;
            put_sess(&app.sessions, uid, s);
            render_list(&app, &bot, uid).await;
        }
        "settings" => {
            s.screen = Screen::Settings;
            put_sess(&app.sessions, uid, s);
            render_settings(&app, &bot, uid).await;
        }
        "add" => {
            s.screen = Screen::Add;
            send_or_edit(
                &bot,
                uid,
                &mut s,
                "*➕ Добавить торрент*\n\nОтправьте `\\.torrent` файл или Magnet\\-ссылку:",
                cancel_kb(),
            )
            .await;
            put_sess(&app.sessions, uid, s);
        }
        "noop" => {
            put_sess(&app.sessions, uid, s);
        }
        "unpin" => {
            s.pinned_hash = None;
            put_sess(&app.sessions, uid, s);
            render_list(&app, &bot, uid).await;
        }
        d if d.starts_with("torrent:") => {
            let ih = d[8..].to_string();
            s.screen = Screen::Torrent;
            s.current_hash = Some(ih.clone());
            put_sess(&app.sessions, uid, s);
            render_torrent(&app, &bot, uid, &ih).await;
        }
        d if d.starts_with("pin:") => {
            let ih = d[4..].to_string();
            s.pinned_hash = Some(ih.clone());
            put_sess(&app.sessions, uid, s);
            render_torrent(&app, &bot, uid, &ih).await;
        }
        d if d.starts_with("pause:") => {
            let ih = d[6..].to_string();
            app.engine.pause(&ih).await;
            put_sess(&app.sessions, uid, s);
            render_torrent(&app, &bot, uid, &ih).await;
        }
        d if d.starts_with("resume:") => {
            let ih = d[7..].to_string();
            app.engine.resume(&ih).await;
            put_sess(&app.sessions, uid, s);
            render_torrent(&app, &bot, uid, &ih).await;
        }
        d if d.starts_with("del_confirm:") => {
            let ih = d[12..].to_string();
            let name = app
                .db
                .get_torrent(&ih)
                .await
                .and_then(|r| r.name)
                .unwrap_or_else(|| ih[..12.min(ih.len())].to_string());
            s.screen = Screen::DelConfirm;
            send_or_edit(
                &bot,
                uid,
                &mut s,
                &format!("*🗑 Удалить торрент?*\n`{}`", md(&name)),
                kb(vec![
                    vec![
                        btn("Оставить файлы", format!("del:{}:0", ih)),
                        btn("Удалить с файлами", format!("del:{}:1", ih)),
                    ],
                    vec![btn("Отмена", format!("torrent:{}", ih))],
                ]),
            )
            .await;
            put_sess(&app.sessions, uid, s);
        }
        d if d.starts_with("del:") => {
            let parts: Vec<&str> = d.splitn(3, ':').collect();
            if parts.len() == 3 {
                let ih = parts[1];
                let del_files = parts[2] == "1";
                app.engine.remove(ih, del_files).await;
                app.db.set_status(ih, "removed").await;
                if s.pinned_hash.as_deref() == Some(ih) {
                    s.pinned_hash = None;
                }
                s.screen = Screen::List;
            }
            put_sess(&app.sessions, uid, s);
            render_list(&app, &bot, uid).await;
        }
        d if d.starts_with("files:") => {
            let ih = d[6..].to_string();
            s.screen = Screen::Files;
            s.selected = HashSet::new();
            s.files_ih = Some(ih.clone());
            s.file_page = 0;
            put_sess(&app.sessions, uid, s);
            render_files(&app, &bot, uid, &ih, 0).await;
        }
        d if d.starts_with("fpage:") => {
            let mut it = d[6..].splitn(2, ':');
            let ih = it.next().unwrap_or("").to_string();
            let page = it.next().and_then(|p| p.parse().ok()).unwrap_or(0);
            put_sess(&app.sessions, uid, s);
            render_files(&app, &bot, uid, &ih, page).await;
        }
        d if d.starts_with("ftoggle:") => {
            let mut it = d[8..].splitn(2, ':');
            let ih = it.next().unwrap_or("").to_string();
            let idx: usize = it.next().and_then(|i| i.parse().ok()).unwrap_or(0);
            if s.selected.contains(&idx) {
                s.selected.remove(&idx);
            } else {
                s.selected.insert(idx);
            }
            let page = s.file_page;
            put_sess(&app.sessions, uid, s);
            render_files(&app, &bot, uid, &ih, page).await;
        }
        d if d.starts_with("fall:") => {
            let ih = d[5..].to_string();
            if let Some(r) = app.db.get_torrent(&ih).await {
                let files = app.db.get_files(r.id).await;
                let all: HashSet<usize> = files.iter().map(|f| f.idx_usize()).collect();
                s.selected = if s.selected == all {
                    HashSet::new()
                } else {
                    all
                };
            }
            let page = s.file_page;
            put_sess(&app.sessions, uid, s);
            render_files(&app, &bot, uid, &ih, page).await;
        }
        d if d.starts_with("fapply:") => {
            let ih = d[7..].to_string();
            if s.selected.is_empty() {
                send_or_edit(
                    &bot,
                    uid,
                    &mut s,
                    "⚠️ *Выберите хотя бы один файл*",
                    kb(vec![vec![btn("◀️ Назад", format!("files:{}", ih))]]),
                )
                .await;
                put_sess(&app.sessions, uid, s);
                return Ok(());
            }
            let selected = s.selected.clone();
            match app.engine.apply_file_selection(&ih, &selected).await {
                Ok(_) => {
                    s.screen = Screen::Torrent;
                    put_sess(&app.sessions, uid, s);
                    render_torrent(&app, &bot, uid, &ih).await;
                }
                Err(e) => {
                    let estr = e.to_string();
                    send_or_edit(
                        &bot,
                        uid,
                        &mut s,
                        &format!("❌ *Ошибка*\n`{}`", md(&estr[..estr.len().min(80)])),
                        back_kb(),
                    )
                    .await;
                    put_sess(&app.sessions, uid, s);
                }
            }
        }
        d if d.starts_with("lpage:") => {
            s.list_page = d[6..].parse().unwrap_or(0);
            s.screen = Screen::List;
            put_sess(&app.sessions, uid, s);
            render_list(&app, &bot, uid).await;
        }
        d if d.starts_with("set_dl:") => {
            let val: u64 = d[7..].parse().unwrap_or(0);
            app.db.set_setting("dl_limit", &val.to_string()).await;
            put_sess(&app.sessions, uid, s);
            render_settings(&app, &bot, uid).await;
        }
        d if d.starts_with("set_ul:") => {
            let val: u64 = d[7..].parse().unwrap_or(0);
            app.db.set_setting("ul_limit", &val.to_string()).await;
            put_sess(&app.sessions, uid, s);
            render_settings(&app, &bot, uid).await;
        }
        d if d.starts_with("open_folder:") => {
            let ih = d[12..].to_string();
            // Находим папку торрента: либо save_path из БД, либо download_dir
            let folder = app
                .db
                .get_torrent(&ih)
                .await
                .and_then(|r| r.save_path)
                .unwrap_or_else(|| app.cfg.download_dir.to_string_lossy().to_string());
            let fm = app.cfg.file_manager.clone();
            info!(file_manager=%fm, folder=%folder, "Открываем папку");
            match tokio::process::Command::new(&fm).arg(&folder).spawn() {
                Ok(_) => {
                    send_or_edit(
                        &bot,
                        uid,
                        &mut s,
                        &format!("📂 Открываю `{}` в `{}`", md(&folder), md(&fm)),
                        back_kb(),
                    )
                    .await;
                }
                Err(e) => {
                    error!(file_manager=%fm, err=%e, "Не удалось запустить файловый менеджер");
                    send_or_edit(
                        &bot,
                        uid,
                        &mut s,
                        &format!(
                            "❌ Не удалось запустить `{}`\n`{}`",
                            md(&fm),
                            md(&e.to_string())
                        ),
                        back_kb(),
                    )
                    .await;
                }
            }
            put_sess(&app.sessions, uid, s);
        }
        _ => {
            put_sess(&app.sessions, uid, s);
        }
    }
    Ok(())
}

// ═══════════════════════════════════════════════════════════════════════
// PROGRESS LOOP
// ═══════════════════════════════════════════════════════════════════════

async fn progress_loop(bot: Bot, app: AppState) {
    let interval = app.cfg.update_interval;
    let timeout = app.cfg.magnet_timeout;

    loop {
        tokio::time::sleep(interval).await;

        // Обновляем накопленный трафик со всех торрентов в БД
        // (librqbit считает с момента запуска, храним дельту через previous snapshot)
        // Упрощённо: берём текущие progress_bytes как прокси скачанного
        // Полный трафик через live stats
        {
            let stats = app.engine.all_live_stats();
            for (ih, st) in &stats {
                if st.dl_rate > 0.0 || st.ul_rate > 0.0 {
                    // bytes за один тик (update_interval секунд)
                    let secs = app.cfg.update_interval.as_secs_f64();
                    let dl = (st.dl_rate * secs) as i64;
                    let ul = (st.ul_rate * secs) as i64;
                    app.db.add_traffic("dl", dl).await;
                    app.db.add_traffic("ul", ul).await;
                    app.db.update_torrent_traffic(ih, dl, ul).await;
                }
            }
        }

        // Собираем uid без блокировки всей карты надолго
        let uids: Vec<i64> = app.sessions.iter().map(|e| *e.key()).collect();

        for uid in uids {
            let sess = get_sess(&app.sessions, uid);
            if sess.screen.no_auto_update() {
                if sess.screen != Screen::MagnetWait {
                    continue;
                }
                let ih = match &sess.current_hash {
                    Some(h) => h.clone(),
                    None => continue,
                };
                let elapsed = sess
                    .magnet_added
                    .map(|t| t.elapsed())
                    .unwrap_or(Duration::ZERO);

                if elapsed > timeout {
                    app.engine.remove(&ih, false).await;
                    app.db.set_error(&ih, "metadata_timeout").await;
                    let mut s = get_sess(&app.sessions, uid);
                    s.screen = Screen::List;
                    send_or_edit(
                        &bot,
                        uid,
                        &mut s,
                        &format!(
                            "⏱ *Таймаут метаданных* \\({}с\\)\n_Торрент не ответил_",
                            elapsed.as_secs()
                        ),
                        back_kb(),
                    )
                    .await;
                    put_sess(&app.sessions, uid, s);
                    continue;
                }

                if let Some(row) = app.db.get_torrent(&ih).await {
                    if app.db.count_files(row.id).await == 0 {
                        if let Some(handle) = app.engine.handles.get(&ih) {
                            let extracted = handle.with_metadata(|meta| {
                                let name = meta
                                    .name
                                    .clone()
                                    .unwrap_or_else(|| ih[..8.min(ih.len())].to_string());
                                let total: i64 = meta
                                    .info
                                    .iter_file_details()
                                    .map(|it| it.map(|d| d.len as i64).sum::<i64>())
                                    .unwrap_or(0);
                                let files: Vec<FileInfo> = meta
                                    .info
                                    .iter_file_details()
                                    .map(|it| {
                                        it.enumerate()
                                            .map(|(i, d)| FileInfo {
                                                idx: i,
                                                path: d
                                                    .filename
                                                    .to_string()
                                                    .unwrap_or_else(|_| format!("file_{}", i)),
                                                size: d.len as u64,
                                            })
                                            .collect::<Vec<_>>()
                                    })
                                    .unwrap_or_default();
                                (name, total, files)
                            });

                            if let Ok((name, total, files)) = extracted {
                                if !files.is_empty() {
                                    app.db.update_meta(&ih, &name, total).await;
                                    app.db.store_files(row.id, &files).await;
                                    info!(
                                        "Magnet метадані отримано: {} ({} файлів)",
                                        name,
                                        files.len()
                                    );
                                }
                            }
                        }
                    }
                }

                let secs = elapsed.as_secs();
                let dots = "\\.".repeat((secs % 3) as usize + 1);
                let mut s = get_sess(&app.sessions, uid);
                send_or_edit(
                    &bot,
                    uid,
                    &mut s,
                    &format!(
                        "⏳ *Получение метаданных{}*\n_Ждём {}с / {}с_",
                        dots,
                        secs,
                        timeout.as_secs()
                    ),
                    cancel_kb(),
                )
                .await;
                put_sess(&app.sessions, uid, s);
                continue;
            }

            match sess.screen {
                Screen::Torrent => {
                    if let Some(ih) = sess.current_hash.clone() {
                        render_torrent(&app, &bot, uid, &ih).await;
                    }
                }
                Screen::List if sess.pinned_hash.is_some() => {
                    if let Some(ref ph) = sess.pinned_hash.clone() {
                        if let Some(st) = app.engine.live_stats(ph) {
                            if !st.is_seed && !st.paused {
                                render_list(&app, &bot, uid).await;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════
// MAIN
// ═══════════════════════════════════════════════════════════════════════

#[tokio::main]
async fn main() -> Result<()> {
    // RUST_LOG управляет уровнем.
    // Дефолт: свои логи INFO, шумные крейты на WARN/ERROR
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        "info,librqbit=warn,hyper=warn,hyper_util=warn,reqwest=warn,teloxide=warn,sqlx=warn,h2=warn"
            .parse()
            .unwrap()
    });
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true) // показывает модуль-источник
        .with_level(true)
        .compact() // однострочный формат
        .init();

    let cfg = Arc::new(Config::from_env());

    info!("╔══════════════════════════════════════════════╗");
    info!("║         torrent-bot  starting up             ║");
    info!("╠══════════════════════════════════════════════╣");
    info!("║ allowed_users   : {:?}", cfg.allowed_users);
    info!("║ download_dir    : {}", cfg.download_dir.display());
    info!("║ db_path         : {}", cfg.db_path);
    info!("║ update_interval : {}s", cfg.update_interval.as_secs());
    info!("║ magnet_timeout  : {}s", cfg.magnet_timeout.as_secs());
    info!("║ list_page_size  : {}", cfg.list_page_size);
    info!("║ file_manager    : {}", cfg.file_manager);
    info!("╚══════════════════════════════════════════════╝");

    let db = Db::new(&cfg.db_path).await?;

    info!("Инициализация torrent-движка...");
    let engine = Engine::new(db.clone(), cfg.clone()).await?;

    let sessions: Sessions = Arc::new(DashMap::new());

    let app = AppState {
        engine: engine.clone(),
        db: db.clone(),
        sessions: sessions.clone(),
        cfg: cfg.clone(),
    };

    let bot = Bot::new(&cfg.bot_token);
    match bot.get_me().await {
        Ok(me) => info!(
            "✅ Подключились к боту: @{} (id: {}, name: {})",
            me.username(),
            me.id,
            me.full_name(),
        ),
        Err(e) => error!("❌ Не удалось получить инфо о боте: {}", e),
    }
    info!("Бот запущен.");

    {
        let bot2 = bot.clone();
        let app2 = app.clone();
        tokio::spawn(async move { progress_loop(bot2, app2).await });
    }

    let handler = dptree::entry()
        .branch(
            Update::filter_message()
                .branch(
                    dptree::filter(|msg: Message| {
                        msg.text().map(|t| t == "/start").unwrap_or(false)
                    })
                    .endpoint(on_start),
                )
                .branch(
                    dptree::filter(|msg: Message| msg.document().is_some()).endpoint(on_document),
                )
                .branch(dptree::filter(|msg: Message| msg.text().is_some()).endpoint(on_text)),
        )
        .branch(Update::filter_callback_query().endpoint(on_callback));

    Dispatcher::builder(bot, handler)
        .dependencies(dptree::deps![app])
        .enable_ctrlc_handler()
        .build()
        .dispatch()
        .await;

    Ok(())
}
