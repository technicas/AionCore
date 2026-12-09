use std::net::TcpListener;
use std::time::Duration;

use crate::error::OfficeError;

/// BUG-036: a loopback `connect` to a silently-dropping port inherits the OS
/// SYN-retry timeout (~2s on Windows). The readiness probe polls for a child
/// process, so one slow connect must not consume the whole budget.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);

pub fn allocate_port() -> Result<u16, OfficeError> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    Ok(port)
}

pub async fn is_port_listening(port: u16) -> bool {
    is_port_listening_with_timeout(port, CONNECT_TIMEOUT).await
}

/// Probe with an explicit connect timeout. Both a refused connection (RST, the
/// common "nothing is listening yet" case) and a timed-out one are reported as
/// "not listening", but the logs distinguish them.
pub(crate) async fn is_port_listening_with_timeout(port: u16, timeout: Duration) -> bool {
    match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(("127.0.0.1", port))).await {
        Ok(Ok(_)) => true,
        Ok(Err(error)) => {
            tracing::debug!(
                port,
                reason = "connect_error",
                error = %error,
                "port probe: connection refused/unreachable; treating as not listening"
            );
            false
        }
        Err(_) => {
            tracing::debug!(
                port,
                reason = "timeout",
                timeout_ms = timeout.as_millis() as u64,
                "port probe: connect timed out; treating as not listening"
            );
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allocate_port_returns_nonzero() {
        let port = allocate_port().unwrap();
        assert!(port > 0);
    }

    #[test]
    fn allocate_port_returns_different_ports() {
        let p1 = allocate_port().unwrap();
        let p2 = allocate_port().unwrap();
        assert_ne!(p1, p2);
    }

    #[tokio::test]
    async fn is_port_listening_false_for_unused_port() {
        let port = allocate_port().unwrap();
        assert!(!is_port_listening(port).await);
    }

    #[tokio::test]
    async fn is_port_listening_true_for_active_port() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(is_port_listening(port).await);
    }

    // BUG-036: a deadline that fires before the connect completes must count as
    // "not listening" (and not hang). `timeout` polls the timer first, so a
    // 1ns deadline is deterministic even against a listening port.
    #[tokio::test]
    async fn connect_timeout_counts_as_not_listening() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        assert!(
            !is_port_listening_with_timeout(port, Duration::from_nanos(1)).await,
            "an elapsed connect timeout is 'not listening'"
        );
    }
}
