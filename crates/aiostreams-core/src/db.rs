use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::task;

use crate::crypto::{
    decrypt_string, derive_key, encrypt_string, generate_uuid, get_text_hash, is_encrypted,
    verify_hash,
};
use crate::error::{ApiError, ErrorCode};
use crate::models::UserData;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoredUserRecord {
    pub uuid: String,
    pub password_hash: String,
    pub config_salt: String,
    pub encrypted_config: String,
    pub created_at: String,
    pub updated_at: String,
    pub last_accessed_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreatedUserCredentials {
    pub uuid: String,
    pub encrypted_password: String,
}

/// Thread-safe SQLite database handle backing users, aliases, templates, and SQL cache.
#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
}

impl Database {
    pub fn open(sqlite_path: &str) -> Result<Self, ApiError> {
        if sqlite_path != ":memory:" {
            if let Some(parent) = Path::new(sqlite_path).parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        ApiError::with_message(
                            ErrorCode::DatabaseError,
                            format!("Failed to create DB directory: {e}"),
                        )
                    })?;
                }
            }
        }
        let conn = if sqlite_path == ":memory:" {
            Connection::open_in_memory()
        } else {
            Connection::open(sqlite_path)
        }
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;

        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA foreign_keys = ON;
            CREATE TABLE IF NOT EXISTS users (
                uuid TEXT PRIMARY KEY,
                password_hash TEXT NOT NULL,
                config_salt TEXT NOT NULL,
                encrypted_config TEXT NOT NULL,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                last_accessed_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS aliases (
                alias TEXT PRIMARY KEY,
                uuid TEXT NOT NULL,
                encrypted_password TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS templates (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                description TEXT NOT NULL,
                author TEXT NOT NULL,
                category TEXT NOT NULL,
                version TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cache_entries (
                cache_key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );
            ",
        )
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub async fn ping(&self) -> Result<(), ApiError> {
        let conn = Arc::clone(&self.conn);
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .query_row("SELECT 1", [], |row| row.get::<_, i64>(0))
                .map(|_| ())
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }

    pub async fn user_count(&self) -> Result<i64, ApiError> {
        let conn = Arc::clone(&self.conn);
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .query_row("SELECT COUNT(*) FROM users", [], |row| row.get::<_, i64>(0))
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }

    pub async fn check_user_exists(&self, uuid: &str) -> Result<bool, ApiError> {
        let conn = Arc::clone(&self.conn);
        let uuid = uuid.to_string();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            let found: Option<String> = guard
                .query_row("SELECT uuid FROM users WHERE uuid = ?1", params![uuid], |r| {
                    r.get(0)
                })
                .optional()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            Ok(found.is_some())
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }

    pub async fn create_user(
        &self,
        mut config: UserData,
        password: &str,
    ) -> Result<CreatedUserCredentials, ApiError> {
        if password.len() < 6 {
            return Err(ApiError::new(ErrorCode::UserNewPasswordTooShort));
        }
        let uuid = generate_uuid();
        let encrypted_password = encrypt_string(password, None)?;
        config.uuid = Some(uuid.clone());
        config.encrypted_password = Some(encrypted_password.clone());

        let password_hash = get_text_hash(password)?;
        let (key, salt) = derive_key(password, None);
        let config_json = serde_json::to_string(&config)
            .map_err(|e| ApiError::with_message(ErrorCode::UserInvalidConfig, e.to_string()))?;
        let encrypted_config = encrypt_string(&config_json, Some(&key))?;
        let now = Utc::now().to_rfc3339();

        let conn = Arc::clone(&self.conn);
        let uuid_clone = uuid.clone();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .execute(
                    "INSERT INTO users (uuid, password_hash, config_salt, encrypted_config, created_at, updated_at, last_accessed_at) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        uuid_clone,
                        password_hash,
                        salt,
                        encrypted_config,
                        now,
                        now,
                        now
                    ],
                )
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            Ok::<_, ApiError>(())
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))??;

        Ok(CreatedUserCredentials {
            uuid,
            encrypted_password,
        })
    }

    pub async fn get_user(&self, uuid: &str, password_or_encrypted: &str) -> Result<UserData, ApiError> {
        let plain_password = if is_encrypted(password_or_encrypted) {
            decrypt_string(password_or_encrypted, None)?
        } else {
            password_or_encrypted.to_string()
        };

        let conn = Arc::clone(&self.conn);
        let uuid_owned = uuid.to_string();
        let record: Option<StoredUserRecord> = task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .query_row(
                    "SELECT uuid, password_hash, config_salt, encrypted_config, created_at, updated_at, last_accessed_at FROM users WHERE uuid = ?1",
                    params![uuid_owned],
                    |row| {
                        Ok(StoredUserRecord {
                            uuid: row.get(0)?,
                            password_hash: row.get(1)?,
                            config_salt: row.get(2)?,
                            encrypted_config: row.get(3)?,
                            created_at: row.get(4)?,
                            updated_at: row.get(5)?,
                            last_accessed_at: row.get(6)?,
                        })
                    },
                )
                .optional()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))??;

        let record = record.ok_or_else(|| ApiError::new(ErrorCode::UserInvalidDetails))?;
        if !verify_hash(&plain_password, &record.password_hash) {
            return Err(ApiError::new(ErrorCode::AddonPasswordInvalid));
        }

        let (key, _) = derive_key(&plain_password, Some(&record.config_salt));
        let json_str = decrypt_string(&record.encrypted_config, Some(&key))?;
        let mut user_data: UserData = serde_json::from_str(&json_str)
            .map_err(|e| ApiError::with_message(ErrorCode::UserInvalidConfig, e.to_string()))?;
        user_data.uuid = Some(record.uuid);
        if is_encrypted(password_or_encrypted) {
            user_data.encrypted_password = Some(password_or_encrypted.to_string());
        } else {
            user_data.encrypted_password = Some(encrypt_string(&plain_password, None)?);
        }

        // Update last_accessed_at best-effort.
        let conn2 = Arc::clone(&self.conn);
        let uuid_touch = uuid.to_string();
        let now = Utc::now().to_rfc3339();
        let _ = task::spawn_blocking(move || {
            if let Ok(guard) = conn2.lock() {
                let _ = guard.execute(
                    "UPDATE users SET last_accessed_at = ?1 WHERE uuid = ?2",
                    params![now, uuid_touch],
                );
            }
        });

        Ok(user_data)
    }

    pub async fn update_user(
        &self,
        uuid: &str,
        password: &str,
        mut config: UserData,
    ) -> Result<CreatedUserCredentials, ApiError> {
        let existing = self.get_user(uuid, password).await?;
        let plain_password = if is_encrypted(password) {
            decrypt_string(password, None)?
        } else {
            password.to_string()
        };
        let encrypted_password = match existing.encrypted_password {
            Some(p) => p,
            None => encrypt_string(&plain_password, None)?,
        };
        config.uuid = Some(uuid.to_string());
        config.encrypted_password = Some(encrypted_password.clone());

        let (key, salt) = derive_key(&plain_password, None);
        let config_json = serde_json::to_string(&config)
            .map_err(|e| ApiError::with_message(ErrorCode::UserInvalidConfig, e.to_string()))?;
        let encrypted_config = encrypt_string(&config_json, Some(&key))?;
        let now = Utc::now().to_rfc3339();

        let conn = Arc::clone(&self.conn);
        let uuid_owned = uuid.to_string();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .execute(
                    "UPDATE users SET config_salt = ?1, encrypted_config = ?2, updated_at = ?3, last_accessed_at = ?3 WHERE uuid = ?4",
                    params![salt, encrypted_config, now, uuid_owned],
                )
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            Ok::<_, ApiError>(())
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))??;

        Ok(CreatedUserCredentials {
            uuid: uuid.to_string(),
            encrypted_password,
        })
    }

    pub async fn delete_user(&self, uuid: &str, password: &str) -> Result<(), ApiError> {
        let _ = self.get_user(uuid, password).await?;
        let conn = Arc::clone(&self.conn);
        let uuid_owned = uuid.to_string();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .execute("DELETE FROM users WHERE uuid = ?1", params![uuid_owned])
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            Ok::<_, ApiError>(())
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }

    pub async fn set_alias(
        &self,
        alias: &str,
        uuid: &str,
        encrypted_password: &str,
    ) -> Result<(), ApiError> {
        let conn = Arc::clone(&self.conn);
        let alias = alias.to_string();
        let uuid = uuid.to_string();
        let encrypted_password = encrypted_password.to_string();
        let now = Utc::now().to_rfc3339();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .execute(
                    "INSERT OR REPLACE INTO aliases (alias, uuid, encrypted_password, created_at) VALUES (?1, ?2, ?3, ?4)",
                    params![alias, uuid, encrypted_password, now],
                )
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            Ok::<_, ApiError>(())
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }

    pub async fn resolve_alias(&self, alias: &str) -> Result<Option<(String, String)>, ApiError> {
        let conn = Arc::clone(&self.conn);
        let alias = alias.to_string();
        task::spawn_blocking(move || {
            let guard = conn
                .lock()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?;
            guard
                .query_row(
                    "SELECT uuid, encrypted_password FROM aliases WHERE alias = ?1",
                    params![alias],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
                )
                .optional()
                .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))
        })
        .await
        .map_err(|e| ApiError::with_message(ErrorCode::DatabaseError, e.to_string()))?
    }
}
