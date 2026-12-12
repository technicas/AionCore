use aionui_db::DbError;

/// Assistant-domain error used below the HTTP boundary.
#[derive(Debug, thiserror::Error)]
pub enum AssistantError {
    #[error("Not found: {0}")]
    NotFound(String),

    #[error("Bad request: {0}")]
    BadRequest(String),

    /// Uploaded avatar exceeds the size cap. Its own variant so the HTTP
    /// boundary can answer 413 instead of folding it into 400.
    #[error("Payload too large: {0}")]
    PayloadTooLarge(String),

    /// Uploaded avatar bytes are not one of the accepted image formats. Its own
    /// variant so the HTTP boundary can answer 415.
    #[error("Unsupported media type: {0}")]
    UnsupportedMediaType(String),

    #[error("Forbidden: {0}")]
    Forbidden(String),

    #[error("Conflict: {0}")]
    Conflict(String),

    #[error("Internal error: {0}")]
    Internal(String),

    /// Assistant storage bootstrap lost a concurrent-startup race and exhausted
    /// its retries (Sentry 135525166 Option B). Distinct from a genuine failure
    /// so the router can emit a benign, recoverable boundary stage. Constructed
    /// only by the bootstrap retry path — never by `From<DbError>`.
    #[error("Concurrent bootstrap contention: {0}")]
    ConcurrentBootstrapContention(String),
}

impl From<DbError> for AssistantError {
    fn from(error: DbError) -> Self {
        match error {
            DbError::NotFound(message) => Self::NotFound(message),
            DbError::Conflict(message) => Self::Conflict(message),
            other => Self::Internal(other.to_string()),
        }
    }
}
