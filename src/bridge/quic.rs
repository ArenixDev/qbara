use std::sync::Mutex;
use std::time::Duration;

use crate::error::BoxError;
use crate::traits::BridgeTransport;

/// Configuration needed to establish or accept a QUIC connection.
pub struct QuicEndpointConfig {
    /// Server name for TLS verification.
    pub server_name: String,
    /// Remote socket address to connect to.
    pub remote_addr: std::net::SocketAddr,
    /// TLS client configuration (rustls).
    pub client_config: quinn::ClientConfig,
}

/// Bridge transport over QUIC, wrapping the `quinn` async library in a
/// synchronous interface.
///
/// Per Decision Chain 2, each `send()`/`recv()` call creates a temporary
/// single-threaded tokio runtime and uses `block_on` to drive the async
/// operations. This avoids requiring a long-lived async runtime in the
/// synchronous bridge layer.
///
/// The underlying `quinn::Connection` is established lazily on first use
/// and cached for subsequent calls. Each `send()` opens a new unidirectional
/// stream; each `recv()` accepts a unidirectional stream from the remote.
///
/// Wire format: 4-byte LE length prefix followed by payload bytes (same
/// framing as `UnixSocketTransport`).
pub struct QuicTransport {
    endpoint_config: QuicEndpointConfig,
    connection: Mutex<Option<quinn::Connection>>,
}

impl QuicTransport {
    /// Create a new QUIC transport with the given endpoint configuration.
    /// The actual connection is established lazily on the first send or recv.
    pub fn new(config: QuicEndpointConfig) -> Self {
        Self {
            endpoint_config: config,
            connection: Mutex::new(None),
        }
    }

    /// Wrap an already-established `quinn::Connection`.
    pub fn from_connection(connection: quinn::Connection, config: QuicEndpointConfig) -> Self {
        Self {
            endpoint_config: config,
            connection: Mutex::new(Some(connection)),
        }
    }

    /// Ensure a connection is established, returning a clone of the
    /// `quinn::Connection` handle.
    fn ensure_connection(&self) -> Result<quinn::Connection, BoxError> {
        let mut guard = self
            .connection
            .lock()
            .map_err(|e| -> BoxError { format!("quic transport lock poisoned: {e}").into() })?;

        if let Some(conn) = guard.as_ref() {
            // Check if connection is still live
            if conn.close_reason().is_none() {
                return Ok(conn.clone());
            }
            // Connection was closed; drop it and reconnect
            *guard = None;
        }

        // Establish a new connection using a temporary tokio runtime
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| -> BoxError { format!("failed to create tokio runtime: {e}").into() })?;

        let config = &self.endpoint_config;
        let conn = rt.block_on(async {
            // Bind to any available local port
            let endpoint =
                quinn::Endpoint::client("0.0.0.0:0".parse().unwrap()).map_err(|e| -> BoxError {
                    format!("failed to create QUIC endpoint: {e}").into()
                })?;

            let connecting = endpoint
                .connect_with(
                    config.client_config.clone(),
                    config.remote_addr,
                    &config.server_name,
                )
                .map_err(|e| -> BoxError { format!("QUIC connect failed: {e}").into() })?;

            let connection = connecting
                .await
                .map_err(|e| -> BoxError { format!("QUIC connection failed: {e}").into() })?;

            Ok::<quinn::Connection, BoxError>(connection)
        })?;

        *guard = Some(conn.clone());
        Ok(conn)
    }
}

impl BridgeTransport for QuicTransport {
    fn send(&self, bytes: &[u8], timeout: Duration) -> Result<(), BoxError> {
        let connection = self.ensure_connection()?;
        let payload = bytes.to_vec();

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| -> BoxError { format!("failed to create tokio runtime: {e}").into() })?;

        rt.block_on(async {
            let result = tokio::time::timeout(timeout, async {
                let mut send_stream = connection
                    .open_uni()
                    .await
                    .map_err(|e| -> BoxError { format!("QUIC open_uni failed: {e}").into() })?;

                // Write length prefix (4-byte LE)
                let len = payload.len() as u32;
                send_stream
                    .write_all(&len.to_le_bytes())
                    .await
                    .map_err(|e| -> BoxError { format!("QUIC write length failed: {e}").into() })?;

                // Write payload
                send_stream
                    .write_all(&payload)
                    .await
                    .map_err(|e| -> BoxError {
                        format!("QUIC write payload failed: {e}").into()
                    })?;

                // Finish the stream to signal completion
                send_stream
                    .finish()
                    .map_err(|e| -> BoxError { format!("QUIC finish failed: {e}").into() })?;

                Ok::<(), BoxError>(())
            })
            .await;

            match result {
                Ok(inner) => inner,
                Err(_elapsed) => Err("QUIC send timed out".into()),
            }
        })
    }

    fn recv(&self, timeout: Duration) -> Result<Vec<u8>, BoxError> {
        let connection = self.ensure_connection()?;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| -> BoxError { format!("failed to create tokio runtime: {e}").into() })?;

        rt.block_on(async {
            let result = tokio::time::timeout(timeout, async {
                let mut recv_stream = connection
                    .accept_uni()
                    .await
                    .map_err(|e| -> BoxError { format!("QUIC accept_uni failed: {e}").into() })?;

                // Read length prefix (4 bytes)
                let mut len_buf = [0u8; 4];
                recv_stream
                    .read_exact(&mut len_buf)
                    .await
                    .map_err(|e| -> BoxError { format!("QUIC read length failed: {e}").into() })?;
                let len = u32::from_le_bytes(len_buf) as usize;

                // Guard against unreasonably large allocations (16 MiB)
                if len > 16 * 1024 * 1024 {
                    return Err(format!("QUIC frame too large: {len} bytes").into());
                }

                // Read payload
                let mut payload = vec![0u8; len];
                recv_stream
                    .read_exact(&mut payload)
                    .await
                    .map_err(|e| -> BoxError { format!("QUIC read payload failed: {e}").into() })?;

                Ok::<Vec<u8>, BoxError>(payload)
            })
            .await;

            match result {
                Ok(inner) => inner,
                Err(_elapsed) => Err("QUIC recv timed out".into()),
            }
        })
    }
}
