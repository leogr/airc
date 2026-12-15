use super::{Binding, canonical_uuid};
use anyhow::{Context, Result, ensure};
use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

const LIMIT: usize = 128;
const MAX_RECORD: u64 = 8192;

pub(super) fn root() -> Result<PathBuf> {
    #[cfg(unix)]
    {
        directory(&crate::agent_session::default_directory()?)
    }
    #[cfg(not(unix))]
    anyhow::bail!("private upload state requires Unix")
}

#[cfg(unix)]
fn directory(user_root: &Path) -> Result<PathBuf> {
    Ok(std::path::absolute(user_root)?.join(".uploads"))
}

pub(super) fn record_path(root: &Path, upload: &str) -> PathBuf {
    root.join(upload).join("details.json")
}

fn create_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        match fs::symlink_metadata(path) {
            Ok(metadata) => private(&metadata, true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                let parent = path
                    .parent()
                    .context("upload state has no parent directory")?;
                if !parent.exists() {
                    create_dir(parent)?;
                }
                match fs::DirBuilder::new().mode(0o700).create(path) {
                    Ok(()) => File::open(parent)?.sync_all()?,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error.into()),
                }
                private(&fs::symlink_metadata(path)?, true)
            }
            Err(error) => Err(error.into()),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        anyhow::bail!("private upload state requires Unix")
    }
}

fn private(metadata: &fs::Metadata, directory: bool) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            metadata.uid() == rustix::process::geteuid().as_raw()
                && metadata.mode() & 0o077 == 0
                && if directory {
                    metadata.is_dir()
                } else {
                    metadata.is_file()
                },
            "upload state must be owned and private (no symlinks)"
        );
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = (metadata, directory);
        anyhow::bail!("private upload state requires Unix")
    }
}

fn options() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(
            (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
        );
    }
    options.read(true);
    options
}

fn lock_file(path: &Path) -> Result<File> {
    let file = options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    private(&file.metadata()?, false)?;
    Ok(file)
}

fn load(path: &Path) -> Result<Binding> {
    let file = options().open(path)?;
    private(&file.metadata()?, false)?;
    let mut bytes = Vec::new();
    file.take(MAX_RECORD + 1).read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_RECORD,
        "upload state record exceeds 8192 bytes"
    );
    serde_json::from_slice(&bytes).context("invalid upload state record")
}

#[derive(Debug)]
pub(super) struct Slot {
    root: PathBuf,
    dir: PathBuf,
    _active: File,
}

impl Slot {
    pub fn reserve(root: &Path, upload: &str, binding: &Binding) -> Result<Self> {
        if let Some(parent) = root.parent() {
            create_dir(parent)?;
        }
        create_dir(root)?;
        let index = lock_file(&root.join("owner.lock"))?;
        index.lock()?;
        let mut existing = Vec::new();
        for entry in fs::read_dir(root)?.take(LIMIT + 2) {
            let entry = entry?;
            if !entry.file_name().to_str().is_some_and(canonical_uuid) {
                continue;
            }
            let metadata = fs::symlink_metadata(entry.path())?;
            private(&metadata, true)?;
            let prepared = load(&entry.path().join("details.json"))
                .is_ok_and(|record| record.reservation.is_some());
            existing.push((prepared, metadata.modified()?, entry.path()));
        }
        ensure!(
            existing.len() <= LIMIT,
            "upload state has more than 128 records"
        );
        if existing.len() == LIMIT {
            existing.sort();
            let mut reclaimed = false;
            for (_, _, dir) in existing {
                let active = lock_file(&dir.join("owner.lock"))?;
                if active.try_lock().is_ok() {
                    remove_slot(&dir)?;
                    reclaimed = true;
                    break;
                }
            }
            ensure!(reclaimed, "all 128 upload records are active");
        }
        let dir = root.join(upload);
        ensure!(!dir.exists(), "upload ID already exists locally");
        create_dir(&dir)?;
        let active = lock_file(&dir.join("owner.lock"))?;
        active.try_lock()?;
        let slot = Self {
            root: root.into(),
            dir,
            _active: active,
        };
        slot.save(binding)?;
        File::open(root)?.sync_all()?;
        Ok(slot)
    }

    pub fn open(root: &Path, upload: &str) -> Result<(Self, Binding)> {
        if let Some(parent) = root.parent() {
            private(&fs::symlink_metadata(parent)?, true)?;
        }
        private(&fs::symlink_metadata(root)?, true)?;
        let index = lock_file(&root.join("owner.lock"))?;
        index.lock()?;
        let dir = root.join(upload);
        private(&fs::symlink_metadata(&dir)?, true)?;
        let active = lock_file(&dir.join("owner.lock"))?;
        active.try_lock().context("upload record is in use")?;
        let slot = Self {
            root: root.into(),
            dir,
            _active: active,
        };
        let details = load(&slot.path())?;
        Ok((slot, details))
    }

    pub fn path(&self) -> PathBuf {
        self.dir.join("details.json")
    }

    pub fn save(&self, binding: &Binding) -> Result<()> {
        let bytes = serde_json::to_vec(binding)?;
        ensure!(
            bytes.len() as u64 <= MAX_RECORD,
            "upload state record exceeds 8192 bytes"
        );
        let temporary = self.dir.join("details.tmp");
        let mut file = options().write(true).create_new(true).open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, self.path())?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }

    /// Retire the local routing record only after the final result was written.
    pub fn retire(self) {
        let result = (|| {
            let index = lock_file(&self.root.join("owner.lock"))?;
            index.lock()?;
            remove_slot(&self.dir)?;
            File::open(&self.root)?.sync_all()?;
            Ok::<_, anyhow::Error>(())
        })();
        // A later explicit resolve remains safe if retirement failed.
        let _ = result;
    }
}

fn remove_slot(dir: &Path) -> Result<()> {
    for name in ["details.tmp", "details.json", "owner.lock"] {
        match fs::remove_file(dir.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    fs::remove_dir(dir)?;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use crate::upload::{Preparation, Reservation, Scope};

    fn binding() -> Binding {
        Binding {
            config: super::super::ConfigLocation::File(PathBuf::from("/ignored/client.toml")),
            origin: "http://127.0.0.1:1".into(),
            unix: None,
            scope: Scope {
                account: "alice".into(),
                channel: "#work".into(),
                staged: false,
            },
            preparation: Preparation {
                upload: uuid::Uuid::new_v4().to_string(),
                filename: "file.txt".into(),
                bytes: 1,
                sha256: crate::config::token_hash_bytes(b"x"),
            },
            reservation: None,
        }
    }

    #[test]
    fn upload_records_are_independent_of_a_running_uploads_session() {
        let temp = tempfile::tempdir().unwrap();
        let user_root = temp.path().join("state");
        let session = user_root.join("uploads");
        create_dir(&session).unwrap();
        let session_lock = lock_file(&session.join("owner.lock")).unwrap();
        session_lock.lock().unwrap();
        let root = directory(&user_root).unwrap();
        let (finished, result) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let details = binding();
            let id = &details.preparation.upload;
            let slot = Slot::reserve(&root, id, &details).unwrap();
            drop(slot);
            let (slot, restored) = Slot::open(&root, id).unwrap();
            assert_eq!(restored.preparation, details.preparation);
            slot.retire();
            assert!(!record_path(&root, id).exists());
            finished.send(()).unwrap();
        });
        result
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        worker.join().unwrap();
        drop(session_lock);
    }

    #[test]
    fn upload_state_rotates_inactive_slots_and_preserves_a_live_writer() {
        let temp = tempfile::tempdir().unwrap();
        let directory = directory(&temp.path().join("state")).unwrap();
        let live = binding();
        let live_id = &live.preparation.upload;
        let slot = Slot::reserve(&directory, live_id, &live).unwrap();
        let mut stale = Vec::new();
        for _ in 0..LIMIT {
            let details = binding();
            let id = &details.preparation.upload;
            drop(Slot::reserve(&directory, id, &details).unwrap());
            stale.push(id.clone());
        }
        assert!(slot.path().is_file());
        assert_eq!(
            stale
                .iter()
                .filter(|id| record_path(&directory, id).exists())
                .count(),
            LIMIT - 1
        );
        assert!(Slot::open(&directory, live_id).is_err());
        slot.retire();
        assert!(!record_path(&directory, live_id).exists());
    }

    #[test]
    fn a_failed_completion_never_exposes_a_valid_binding() {
        let temp = tempfile::tempdir().unwrap();
        let directory = directory(&temp.path().join("state")).unwrap();
        let mut details = binding();
        let upload = details.preparation.upload.clone();
        let slot = Slot::reserve(&directory, &upload, &details).unwrap();
        fs::write(slot.dir.join("details.tmp"), b"interrupted write").unwrap();
        let reservation = Reservation {
            upload: upload.clone(),
            artifact: uuid::Uuid::new_v4().to_string(),
            store: uuid::Uuid::new_v4().to_string(),
            incarnation: uuid::Uuid::new_v4().to_string(),
        };
        details.reservation = Some(reservation.clone());
        assert!(slot.save(&details).is_err());
        drop(slot);
        let (_slot, incomplete) = Slot::open(&directory, &upload).unwrap();
        assert!(incomplete.validate(&reservation.id()).is_err());
    }
}
