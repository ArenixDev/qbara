use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Mutex;
use std::time::Duration;

use crate::error::BoxError;
use crate::traits::BridgeTransport;

/// Bridge transport over Unix domain sockets.
///
/// Uses a length-prefixed framing protocol: each message is preceded by a
/// 4-byte little-endian u32 indicating the payload size, followed by that
/// many bytes of payload.
///
/// Interior mutability via `Mutex<UnixStream>` satisfies the `&self` requirement
/// of `BridgeTransport`.
pub struct UnixSocketTransport {
    stream: Mutex<UnixStream>,
}

impl UnixSocketTransport {
    /// Connect to a Unix domain socket at the given filesystem path.
    pub fn connect(path: &str) -> Result<Self, BoxError> {
        let stream = UnixStream::connect(path)?;
        Ok(Self {
            stream: Mutex::new(stream),
        })
    }

    /// Wrap an already-connected `UnixStream` (e.g., from `UnixListener::accept`).
    pub fn from_stream(stream: UnixStream) -> Self {
        Self {
            stream: Mutex::new(stream),
        }
    }
}

impl BridgeTransport for UnixSocketTransport {
    fn send(&self, bytes: &[u8], timeout: Duration) -> Result<(), BoxError> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|e| -> BoxError { format!("unix transport lock poisoned: {e}").into() })?;

        stream.set_write_timeout(Some(timeout))?;

        // Write the 4-byte LE length prefix
        let len = bytes.len() as u32;
        stream.write_all(&len.to_le_bytes())?;

        // Write the payload
        stream.write_all(bytes)?;
        stream.flush()?;

        Ok(())
    }

    fn recv(&self, timeout: Duration) -> Result<Vec<u8>, BoxError> {
        let mut stream = self
            .stream
            .lock()
            .map_err(|e| -> BoxError { format!("unix transport lock poisoned: {e}").into() })?;

        stream.set_read_timeout(Some(timeout))?;

        // Read the 4-byte LE length prefix
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf)?;
        let len = u32::from_le_bytes(len_buf) as usize;

        // Guard against unreasonably large allocations (16 MiB cap)
        if len > 16 * 1024 * 1024 {
            return Err(format!("unix transport frame too large: {len} bytes").into());
        }

        // Read the payload
        let mut payload = vec![0u8; len];
        stream.read_exact(&mut payload)?;

        Ok(payload)
    }
}
