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

/// BUG-036: classified outcome of one bounded connect attempt. A plain enum so
/// the "what counts as listening" decision is unit-testable without a real
/// socket or scheduler timing (a 1ns timeout is NOT a deterministic way to
/// force `Elapsed` — loopback connect can win the race).
#[derive(Debug)]
enum ConnectOutcome {
    Connected,
    Refused(std::io::Error),
    TimedOut { timeout_ms: u64 },
}

pub(crate) async fn is_port_listening_with_timeout(port: u16, timeout: Duration) -> bool {
    let outcome = match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(("127.0.0.1", port))).await {
        Ok(Ok(_)) => ConnectOutcome::Connected,
        Ok(Err(error)) => ConnectOutcome::Refused(error),
        Err(_) => ConnectOutcome::TimedOut {
            timeout_ms: timeout.as_millis() as u64,
        },
    };
    classify_connect_outcome(port, &outcome)
}

/// Both a refused connection (RST — the common "nothing is listening yet"
/// case) and a timed-out one are reported as "not listening", but the logs
/// distinguish them.
fn classify_connect_outcome(port: u16, outcome: &ConnectOutcome) -> bool {
    match outcome {
        ConnectOutcome::Connected => true,
        ConnectOutcome::Refused(error) => {
            tracing::debug!(
                port,
                reason = "connect_error",
                error = %error,
                "port probe: connection refused/unreachable; treating as not listening"
            );
            false
        }
        ConnectOutcome::TimedOut { timeout_ms } => {
            tracing::debug!(
                port,
                reason = "timeout",
                timeout_ms,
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

    // BUG-036: the timeout/refusal → "not listening" mapping is tested on the
    // classified outcome, NOT by racing a tiny timeout against a real connect
    // (loopback connect can complete before the timer fires — that assertion
    // was flaky on the gate). The timeout branch itself is verified on a real
    // device via `reason=timeout` in the logs.
    #[test]
    fn connect_outcome_timeout_and_refusal_are_not_listening() {
        assert!(classify_connect_outcome(1, &ConnectOutcome::Connected));
        assert!(
            !classify_connect_outcome(1, &ConnectOutcome::TimedOut { timeout_ms: 250 }),
            "an elapsed connect timeout is 'not listening'"
        );
        assert!(
            !classify_connect_outcome(
                1,
                &ConnectOutcome::Refused(std::io::Error::from(std::io::ErrorKind::ConnectionRefused))
            ),
            "a refused connect is 'not listening'"
        );
    }
}
