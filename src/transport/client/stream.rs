//! One monotonic budget for all reads and writes in a call.
use super::*;
use std::io::Read;

#[cfg(unix)]
type Socket = UnixStream;
#[cfg(windows)]
type Socket = Option<crate::transport::windows::Pipe>;
#[cfg(not(any(unix, windows)))]
type Socket = std::fs::File;

pub(super) struct Stream {
    pub socket: Socket,
    pub deadline: Option<Instant>,
}

pub(super) fn remaining(deadline: Option<Instant>) -> io::Result<Option<Duration>> {
    match deadline {
        None => Ok(None),
        Some(end) => end
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .map(Some)
            .ok_or_else(|| io::ErrorKind::TimedOut.into()),
    }
}

impl Stream {
    #[cfg(unix)]
    fn transfer<T>(
        &mut self,
        events: libc::c_short,
        mut op: impl FnMut(&mut Socket) -> io::Result<T>,
    ) -> io::Result<T> {
        use std::os::fd::AsRawFd;
        loop {
            remaining(self.deadline)?;
            match op(&mut self.socket) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                other => return other,
            }
            crate::transport::unix::poll(self.socket.as_raw_fd(), events, self.deadline)?;
        }
    }

    pub fn close(&mut self) {
        #[cfg(unix)]
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
        #[cfg(windows)]
        drop(self.socket.take());
    }

    #[cfg(windows)]
    fn pipe(&mut self) -> io::Result<&mut crate::transport::windows::Pipe> {
        let pipe = self.socket.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        pipe.set_deadline(self.deadline);
        Ok(pipe)
    }
}
impl Read for Stream {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        #[cfg(unix)]
        return self.transfer(libc::POLLIN, |s| s.read(b));
        #[cfg(windows)]
        return self.pipe()?.read(b);
        #[cfg(not(any(unix, windows)))]
        self.socket.read(b)
    }
}
impl Write for Stream {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        #[cfg(unix)]
        return self.transfer(libc::POLLOUT, |s| s.write(b));
        #[cfg(windows)]
        return self.pipe()?.write(b);
        #[cfg(not(any(unix, windows)))]
        self.socket.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
