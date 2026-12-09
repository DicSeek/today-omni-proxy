use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    thread,
    time::{Duration, SystemTime},
};

#[cfg(windows)]
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::redact::redact_text;

const LOCK_TIMEOUT: Duration = Duration::from_secs(10);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StorageMode {
    #[default]
    Auto,
    Plain,
}

#[derive(Debug, thiserror::Error)]
pub enum SecretStoreError {
    #[error("credential storage I/O failed ({0})")]
    Io(String),
    #[error("invalid credential storage document")]
    Format,
    #[error(
        "凭据文件无法解析：{path}。请先停止网关，将该文件备份到安全位置，再移走原文件；重新登录或导入 Cookie 重建账号，设备记录将在下次连接时重建。备份可能含明文凭据，请勿公开。"
    )]
    Corrupt { path: String },
    #[error("credential protection is unavailable or failed")]
    Protection,
    #[cfg(windows)]
    #[error("Windows credential protection failed (Win32 error {0})")]
    Dpapi(u32),
}

impl From<io::Error> for SecretStoreError {
    fn from(error: io::Error) -> Self {
        Self::Io(redact_text(&error.to_string()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileFingerprint {
    pub len: u64,
    pub modified: Option<SystemTime>,
    pub sha256: [u8; 32],
}

pub struct FileLockGuard {
    _file: fs::File,
}

#[derive(Clone)]
pub struct SecretStore {
    path: PathBuf,
    mode: StorageMode,
}

impl SecretStore {
    pub fn new(path: impl Into<PathBuf>, mode: StorageMode) -> Self {
        Self {
            path: path.into(),
            mode,
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn lock(&self) -> Result<FileLockGuard, SecretStoreError> {
        self.lock_with_hook(|| {})
    }

    fn lock_with_hook(&self, mut on_wait: impl FnMut()) -> Result<FileLockGuard, SecretStoreError> {
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let file_name = self
            .path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("store");
        let lock_path = parent.join(format!("{file_name}.lock"));
        let deadline = std::time::Instant::now() + LOCK_TIMEOUT;
        // Keep the lock file in place so all processes lock the same inode/file.
        // The OS releases the lock when the owning handle closes, including on crash.
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(FileLockGuard { _file: file }),
                Err(std::fs::TryLockError::WouldBlock) => {
                    on_wait();
                    if std::time::Instant::now() >= deadline {
                        return Err(SecretStoreError::Io(format!(
                            "timed out waiting for lock {}",
                            redact_text(&lock_path.display().to_string())
                        )));
                    }
                    thread::sleep(LOCK_RETRY_INTERVAL);
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error.into()),
            }
        }
    }

    pub fn fingerprint(&self) -> Result<Option<FileFingerprint>, SecretStoreError> {
        let meta = match fs::metadata(&self.path) {
            Ok(meta) => meta,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        let sha256: [u8; 32] = Sha256::digest(&bytes).into();
        Ok(Some(FileFingerprint {
            len: meta.len(),
            modified: meta.modified().ok(),
            sha256,
        }))
    }

    pub fn load<T: DeserializeOwned>(&self) -> Result<Option<T>, SecretStoreError> {
        let bytes = match fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        self.decode(&bytes).map(Some).map_err(|error| match error {
            SecretStoreError::Format => SecretStoreError::Corrupt {
                path: redact_text(&self.path.display().to_string()),
            },
            other => other,
        })
    }

    fn decode<T: DeserializeOwned>(&self, bytes: &[u8]) -> Result<T, SecretStoreError> {
        let mut document: Value =
            serde_json::from_slice(bytes).map_err(|_| SecretStoreError::Format)?;
        match document.get("storage").and_then(Value::as_str) {
            Some("plain-v1") => serde_json::from_value(
                document
                    .as_object_mut()
                    .and_then(|object| object.remove("data"))
                    .ok_or(SecretStoreError::Format)?,
            )
            .map_err(|_| SecretStoreError::Format),
            Some("dpapi-v1") => self.load_protected(&document),
            _ => Err(SecretStoreError::Format),
        }
    }

    pub fn save<T: Serialize>(&self, value: &T) -> Result<(), SecretStoreError> {
        let document = self.envelope(value)?;
        let bytes = serde_json::to_vec(&document).map_err(|_| SecretStoreError::Format)?;
        let parent = self
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        fs::create_dir_all(parent)?;
        let temp = parent.join(format!(".secret-{}.tmp", Uuid::new_v4()));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        let written = file.write_all(&bytes).and_then(|()| file.sync_all());
        drop(file);
        let replaced = written.and_then(|()| fs::rename(&temp, &self.path));
        if let Err(error) = replaced {
            let _ = fs::remove_file(&temp);
            return Err(error.into());
        }
        Ok(())
    }

    fn envelope<T: Serialize>(&self, value: &T) -> Result<Value, SecretStoreError> {
        #[cfg(windows)]
        if self.mode == StorageMode::Auto {
            let bytes = serde_json::to_vec(value).map_err(|_| SecretStoreError::Format)?;
            return Ok(json!({
                "storage": "dpapi-v1",
                "data": STANDARD.encode(dpapi::protect(&bytes)?),
            }));
        }
        match self.mode {
            StorageMode::Plain | StorageMode::Auto => {
                let value = serde_json::to_value(value).map_err(|_| SecretStoreError::Format)?;
                Ok(json!({"storage": "plain-v1", "data": value}))
            }
        }
    }

    fn load_protected<T: DeserializeOwned>(
        &self,
        _document: &Value,
    ) -> Result<T, SecretStoreError> {
        #[cfg(windows)]
        {
            let data = _document["data"].as_str().ok_or(SecretStoreError::Format)?;
            let bytes = STANDARD
                .decode(data)
                .map_err(|_| SecretStoreError::Format)?;
            serde_json::from_slice(&dpapi::unprotect(&bytes)?).map_err(|_| SecretStoreError::Format)
        }
        #[cfg(not(windows))]
        Err(SecretStoreError::Protection)
    }
}

#[cfg(windows)]
pub(crate) mod dpapi {
    use std::{ptr, slice};

    use windows_sys::Win32::{
        Foundation::{GetLastError, LocalFree},
        Security::Cryptography::{
            CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
        },
    };

    use super::SecretStoreError;

    pub fn protect(input: &[u8]) -> Result<Vec<u8>, SecretStoreError> {
        transform(input, true)
    }

    pub fn unprotect(input: &[u8]) -> Result<Vec<u8>, SecretStoreError> {
        transform(input, false)
    }

    struct LocalBlob(CRYPT_INTEGER_BLOB);

    impl Drop for LocalBlob {
        fn drop(&mut self) {
            if !self.0.pbData.is_null() {
                // DPAPI allocates this buffer with the Win32 local allocator.
                unsafe { LocalFree(self.0.pbData.cast()) };
            }
        }
    }

    fn transform(input: &[u8], protect: bool) -> Result<Vec<u8>, SecretStoreError> {
        let input_blob = CRYPT_INTEGER_BLOB {
            cbData: input
                .len()
                .try_into()
                .map_err(|_| SecretStoreError::Protection)?,
            pbData: input.as_ptr().cast_mut(),
        };
        let mut output = LocalBlob(CRYPT_INTEGER_BLOB {
            cbData: 0,
            pbData: ptr::null_mut(),
        });
        // DPAPI reads the input for the duration of the call and owns the resulting allocation.
        let ok = unsafe {
            if protect {
                CryptProtectData(
                    &input_blob,
                    ptr::null(),
                    ptr::null(),
                    ptr::null(),
                    ptr::null(),
                    CRYPTPROTECT_UI_FORBIDDEN,
                    &mut output.0,
                )
            } else {
                CryptUnprotectData(
                    &input_blob,
                    ptr::null_mut(),
                    ptr::null(),
                    ptr::null(),
                    ptr::null(),
                    CRYPTPROTECT_UI_FORBIDDEN,
                    &mut output.0,
                )
            }
        };
        if ok == 0 {
            return Err(SecretStoreError::Dpapi(unsafe { GetLastError() }));
        }
        if output.0.pbData.is_null() {
            return Err(SecretStoreError::Protection);
        }
        let data = unsafe { slice::from_raw_parts(output.0.pbData, output.0.cbData as usize) };
        Ok(data.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corrupt_storage_reports_recovery_without_document_contents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let store = SecretStore::new(&path, StorageMode::Plain);
        for bytes in [
            "{private-credential",
            r#"{"storage":"unknown","data":"private-credential"}"#,
            r#"{"storage":"plain-v1"}"#,
            r#"{"storage":"plain-v1","data":"private-credential"}"#,
        ] {
            fs::write(&path, bytes).unwrap();
            let error = store.load::<Vec<String>>().unwrap_err().to_string();
            assert!(error.contains(&redact_text(&path.display().to_string())));
            assert!(error.contains("备份"));
            assert!(error.contains("重新登录"));
            assert!(!error.contains("private-credential"));
            assert_eq!(fs::read_to_string(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn plain_storage_replaces_atomically_and_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let store = SecretStore::new(&path, StorageMode::Plain);
        assert!(store.load::<Value>().unwrap().is_none());
        store.save(&json!({"token": "old"})).unwrap();
        let latest = json!({"token": "new"});
        store.save(&latest).unwrap();
        assert_eq!(store.load::<Value>().unwrap(), Some(latest));
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn dropping_an_old_lock_guard_does_not_release_a_newer_holders_lock() {
        use std::sync::mpsc;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let store = SecretStore::new(&path, StorageMode::Plain);
        let first = store.lock().unwrap();

        let (second_waiting_tx, second_waiting_rx) = mpsc::channel();
        let (second_acquired_tx, second_acquired_rx) = mpsc::channel();
        let (release_second_tx, release_second_rx) = mpsc::channel();
        let second_store = store.clone();
        let second = thread::spawn(move || {
            let _guard = second_store
                .lock_with_hook(|| second_waiting_tx.send(()).unwrap())
                .unwrap();
            second_acquired_tx.send(()).unwrap();
            release_second_rx.recv().unwrap();
        });

        second_waiting_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        drop(first);
        second_acquired_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap();

        let (third_waiting_tx, third_waiting_rx) = mpsc::channel();
        let (third_acquired_tx, third_acquired_rx) = mpsc::channel();
        let third_store = store.clone();
        let third = thread::spawn(move || {
            let _guard = third_store
                .lock_with_hook(|| third_waiting_tx.send(()).unwrap())
                .unwrap();
            third_acquired_tx.send(()).unwrap();
        });
        third_waiting_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap();
        let third_acquired_while_second_holds = third_acquired_rx.try_recv().is_ok();

        release_second_tx.send(()).unwrap();
        second.join().unwrap();
        let third_acquired_after_release = third_acquired_rx
            .recv_timeout(Duration::from_secs(1))
            .is_ok();
        third.join().unwrap();

        assert!(
            !third_acquired_while_second_holds,
            "dropping an old lock owner must not release a newer owner's lock"
        );
        assert!(third_acquired_after_release);
    }

    #[cfg(windows)]
    #[test]
    fn native_dpapi_round_trips_or_fails_closed_when_the_profile_is_missing() {
        use windows_sys::Win32::Foundation::ERROR_FILE_NOT_FOUND;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let store = SecretStore::new(&path, StorageMode::Auto);
        let value = json!({"token": "credential-not-on-disk"});
        match store.save(&value) {
            Ok(()) => {
                assert!(
                    !fs::read_to_string(path)
                        .unwrap()
                        .contains("credential-not-on-disk")
                );
                assert_eq!(store.load::<Value>().unwrap(), Some(value));
            }
            Err(SecretStoreError::Dpapi(ERROR_FILE_NOT_FOUND)) => {
                assert!(!path.exists());
                assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
            }
            Err(error) => panic!("{error}"),
        }
    }
}
