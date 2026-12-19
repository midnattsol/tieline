//! Share one Unix socket descriptor across buffered reads, writes and timeout
//! changes. UnixStream implements I/O on shared references, so a blocking read
//! does not hold a lock that prevents an event from being sent.
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct SharedStream(pub Arc<UnixStream>);

impl Read for SharedStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl Write for SharedStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}
