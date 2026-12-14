use std::path::PathBuf;

/// Legacy database filename migrated automatically to `deun.db` on first launch.
const LEGACY_DB_FILENAME: &str = "desss.db";

/// Portable root: directory of the executable. All persistence lives in ./data next to the exe.
/// In dev (cargo run) current_exe is target/debug/deun(.exe) — data still sits next to that exe, never in OS config dirs.
#[derive(Clone, Debug)]
pub struct PortablePaths {
    pub root: PathBuf,
    pub data_dir: PathBuf,
    pub db_path: PathBuf,
    pub log_dir: PathBuf,
    pub vault_key_path: PathBuf,
    pub vault_enc_path: PathBuf,
}

impl PortablePaths {
    pub fn resolve() -> Self {
        let exe = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("."));
        let root = exe
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let data_dir = root.join("data");
        let log_dir = data_dir.join("logs");
        let db_path = data_dir.join("deun.db");
        let vault_key_path = data_dir.join("vault.key");
        let vault_enc_path = data_dir.join("vault.enc");
        Self {
            root,
            data_dir,
            db_path,
            log_dir,
            vault_key_path,
            vault_enc_path,
        }
    }

    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.data_dir)?;
        std::fs::create_dir_all(&self.log_dir)?;
        self.migrate_legacy_db()?;
        Ok(())
    }

    /// One-time seamless migration: if `deun.db` does not exist yet and a legacy
    /// `desss.db` (plus optional `-wal`/`-shm` sidecars) sits in `data_dir`, rename
    /// them in place so existing accounts, strategies, and history are preserved.
    fn migrate_legacy_db(&self) -> std::io::Result<()> {
        if self.db_path.exists() {
            return Ok(());
        }
        let legacy_db = self.data_dir.join(LEGACY_DB_FILENAME);
        if !legacy_db.exists() {
            return Ok(());
        }
        std::fs::rename(&legacy_db, &self.db_path)?;
        for suffix in ["-wal", "-shm"] {
            let legacy_sidecar = self.data_dir.join(format!("{LEGACY_DB_FILENAME}{suffix}"));
            let mut target_os = self.db_path.as_os_str().to_os_string();
            target_os.push(suffix);
            let target_sidecar = PathBuf::from(target_os);
            if legacy_sidecar.exists() && !target_sidecar.exists() {
                std::fs::rename(&legacy_sidecar, &target_sidecar)?;
            }
        }
        Ok(())
    }
}

/// Exe-adjacent `./data` directory (the folder itself is created by
/// `PortablePaths::ensure_dirs`; subdirectories such as `webview` are
/// created on demand by their owners, e.g. WebView2).
pub fn data_dir() -> PathBuf {
    PortablePaths::resolve().data_dir
}

/// Install a panic hook that appends every panic (message, location and
/// backtrace) to ./data/logs/crash.log next to the exe, so a release build
/// with the Windows GUI subsystem never dies silently. Call this as the
/// very first thing in main()/run(), before any code that can panic.
pub fn install_panic_hook() {
    let paths = PortablePaths::resolve();
    let _ = paths.ensure_dirs();
    let crash_log = paths.log_dir.join("crash.log");
    std::panic::set_hook(Box::new(move |info| {
        let ts = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ");
        let backtrace = std::backtrace::Backtrace::force_capture();
        let msg = format!("[{ts}] PANIC {info}\nbacktrace:\n{backtrace}\n---\n");
        eprint!("{msg}");
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&crash_log)
        {
            use std::io::Write;
            let _ = f.write_all(msg.as_bytes());
        }
    }));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_db_migrates_with_sidecars_and_is_idempotent() {
        let root = std::env::temp_dir().join(format!(
            "deun-portable-migrate-{}",
            uuid::Uuid::new_v4()
        ));
        let data_dir = root.join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        std::fs::write(data_dir.join("desss.db"), b"main-db-bytes").unwrap();
        std::fs::write(data_dir.join("desss.db-wal"), b"wal-bytes").unwrap();
        std::fs::write(data_dir.join("desss.db-shm"), b"shm-bytes").unwrap();

        let paths = PortablePaths {
            root: root.clone(),
            data_dir: data_dir.clone(),
            db_path: data_dir.join("deun.db"),
            log_dir: data_dir.join("logs"),
            vault_key_path: data_dir.join("vault.key"),
            vault_enc_path: data_dir.join("vault.enc"),
        };

        // First call migrates legacy db and sidecars.
        paths.ensure_dirs().unwrap();
        assert_eq!(std::fs::read(&paths.db_path).unwrap(), b"main-db-bytes");
        assert_eq!(
            std::fs::read(data_dir.join("deun.db-wal")).unwrap(),
            b"wal-bytes"
        );
        assert_eq!(
            std::fs::read(data_dir.join("deun.db-shm")).unwrap(),
            b"shm-bytes"
        );
        assert!(!data_dir.join("desss.db").exists());
        assert!(!data_dir.join("desss.db-wal").exists());
        assert!(!data_dir.join("desss.db-shm").exists());

        // Second call is idempotent and never overwrites an existing deun.db.
        std::fs::write(&paths.db_path, b"new-db-bytes").unwrap();
        std::fs::write(data_dir.join("desss.db"), b"stale-legacy-bytes").unwrap();
        paths.ensure_dirs().unwrap();
        assert_eq!(std::fs::read(&paths.db_path).unwrap(), b"new-db-bytes");

        let _ = std::fs::remove_dir_all(&root);
    }
}
