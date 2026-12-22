//! Own the directory entry created by bind. Never unlink a caller's file.
use super::*;
use std::fs::{self, File};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt, symlink};

pub(super) struct Endpoint {
    path: PathBuf,
    identity: (u64, u64),
    alias: Option<(PathBuf, (u64, u64))>,
    previous_alias: Option<PathBuf>,
}

fn replace_symlink(target: &Path, alias: &Path) -> io::Result<()> {
    let tmp = alias.with_file_name(format!(".tieline-{}.tmp", crate::new_generation()));
    symlink(target, &tmp)?;
    if let Err(e) = fs::rename(&tmp, alias) {
        let _ = fs::remove_file(tmp);
        return Err(e);
    }
    Ok(())
}

fn identity(path: &Path) -> io::Result<(u64, u64)> {
    let m = path.symlink_metadata()?;
    Ok((m.dev(), m.ino()))
}

fn parent(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
}

fn lock_directories(path: &Path, alias: Option<&Path>) -> io::Result<Vec<File>> {
    // All Tieline instances acquire cooperating directory locks in the same
    // order, even when two aliases live in each other's parent directory.
    let mut dirs = std::collections::BTreeMap::new();
    for p in std::iter::once(path).chain(alias) {
        let dir = File::open(parent(p))?;
        let m = dir.metadata()?;
        if !m.is_dir()
            || (m.mode() & 0o1000 == 0
                && (m.uid() != unsafe { libc::geteuid() } || m.mode() & 0o002 != 0))
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "use an owned socket directory without public write access, or a sticky directory",
            ));
        }
        dirs.insert((m.dev(), m.ino()), dir);
    }
    let start = std::time::Instant::now();
    for dir in dirs.values() {
        loop {
            match dir.try_lock() {
                Ok(()) => break,
                Err(fs::TryLockError::WouldBlock) if start.elapsed() < Duration::from_secs(1) => {
                    thread::sleep(Duration::from_millis(2));
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(dirs.into_values().collect())
}

impl Endpoint {
    pub(super) fn bind(config: &ServerConfig) -> io::Result<(UnixListener, Self)> {
        let path = std::path::absolute(&config.socket_path)?;
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent(&path))?;
        let guard = lock_directories(&path, config.latest_symlink.as_deref())?;
        let listener = UnixListener::bind(&config.socket_path)?;
        let mut endpoint = Self {
            identity: identity(&path)?,
            path,
            alias: None,
            previous_alias: None,
        };
        let result = endpoint.configure(config);
        drop(guard);
        result?;
        listener.set_nonblocking(true)?;
        Ok((listener, endpoint))
    }

    #[cfg(feature = "persistence")]
    pub(super) fn owned_identity(&self) -> (u64, u64) {
        self.identity
    }

    pub(super) fn started(&mut self) {
        self.previous_alias = None;
    }

    fn configure(&mut self, config: &ServerConfig) -> io::Result<()> {
        let meta = self.path.symlink_metadata()?;
        if !meta.file_type().is_socket()
            || meta.uid() != unsafe { libc::geteuid() }
            || (meta.dev(), meta.ino()) != self.identity
        {
            return Err(io::Error::other("socket changed during bind"));
        }
        fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600))?;
        if let Some(alias) = &config.latest_symlink {
            let alias = std::path::absolute(alias)?;
            match alias.symlink_metadata() {
                Ok(m) if m.is_symlink() && m.uid() == unsafe { libc::geteuid() } => {
                    self.previous_alias = Some(fs::read_link(&alias)?);
                    replace_symlink(&self.path, &alias)?;
                }
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "latest path is not an owned symlink",
                    ));
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => symlink(&self.path, &alias)?,
                Err(e) => return Err(e),
            }
            self.alias = Some((alias.clone(), identity(&alias)?));
        }
        Ok(())
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        let alias = self.alias.as_ref().map(|(p, _)| p.as_path());
        let locked = lock_directories(&self.path, alias);
        let include_alias = locked.is_ok();
        let Ok(_guard) = locked.or_else(|_| lock_directories(&self.path, None)) else {
            return;
        };
        if identity(&self.path).ok() != Some(self.identity) {
            return;
        }
        let _ = fs::remove_file(&self.path);
        if include_alias
            && let Some((alias, id)) = &self.alias
            && identity(alias).ok() == Some(*id)
            && fs::read_link(alias).ok().as_ref() == Some(&self.path)
        {
            if let Some(previous) = &self.previous_alias {
                let _ = replace_symlink(previous, alias);
            } else {
                let _ = fs::remove_file(alias);
            }
        }
    }
}

// The caller must additionally hold the persistent writer lock or have
// established that the PID in the socket name no longer exists.
pub(crate) fn remove_stale(path: &Path, previous: (u64, u64)) -> io::Result<bool> {
    let _guard = lock_directories(path, None)?;
    let m = path.symlink_metadata()?;
    if m.file_type().is_socket()
        && m.uid() == unsafe { libc::geteuid() }
        && (m.dev(), m.ino()) == previous
        && matches!(crate::transport::unix::connect(path,Duration::from_millis(25)),Err(e) if e.kind()==io::ErrorKind::ConnectionRefused)
        && identity(path)? == previous
    {
        fs::remove_file(path)?;
        return Ok(true);
    }
    Ok(false)
}

pub(super) fn wait(listener: &UnixListener, stop: &UnixStream) -> io::Result<bool> {
    let fd = |fd| libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    let mut fds = [fd(listener.as_raw_fd()), fd(stop.as_raw_fd())];
    // SAFETY: both descriptors and poll entries remain live during poll.
    if unsafe { libc::poll(fds.as_mut_ptr(), 2, -1) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(fds[1].revents == 0)
}
