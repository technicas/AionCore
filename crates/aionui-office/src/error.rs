#[derive(Debug, thiserror::Error)]
pub enum OfficeError {
    #[error("officecli not found")]
    OfficecliNotFound,

    /// BUG-125: officecli is missing and must not be installed without the
    /// user's explicit consent. Carries the detected version (if any binary
    /// was present but unusable) for the install plan.
    #[error("officecli installation requires user consent")]
    InstallConsentRequired { current_version: Option<String> },

    /// BUG-125: an older officecli is installed; updating requires consent.
    #[error("officecli update requires user consent (installed {current_version})")]
    UpdateConsentRequired { current_version: String },

    #[error("officecli install failed: {0}")]
    InstallFailed(String),

    /// BUG-125: downloaded asset failed SHA-256 verification (or was empty).
    #[error("officecli install verification failed: {0}")]
    InstallVerificationFailed(String),

    /// BUG-125: download failed from both the mirror and the GitHub fallback.
    #[error("officecli download failed: {0}")]
    InstallDownloadFailed(String),

    /// BUG-125: staging or replacing the installed binary failed.
    #[error("officecli write failed: {0}")]
    InstallWriteFailed(String),

    /// BUG-125: no pinned manifest entry for this OS/arch/libc.
    #[error("officecli automatic installation is not supported on this platform: {0}")]
    UnsupportedPlatform(String),

    #[error("preview start failed: {0}")]
    StartFailed(String),

    #[error("port readiness timeout for {0}")]
    PortTimeout(String),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("snapshot error: {0}")]
    Snapshot(String),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("conversion error: {0}")]
    Conversion(String),

    #[error("external tool not found: {0}")]
    ToolNotFound(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_messages() {
        assert_eq!(OfficeError::OfficecliNotFound.to_string(), "officecli not found");
        assert_eq!(
            OfficeError::InstallFailed("installer error".into()).to_string(),
            "officecli install failed: installer error"
        );
        assert_eq!(
            OfficeError::PortTimeout("/a.docx".into()).to_string(),
            "port readiness timeout for /a.docx"
        );
        assert_eq!(
            OfficeError::Conversion("bad data".into()).to_string(),
            "conversion error: bad data"
        );
        assert_eq!(
            OfficeError::ToolNotFound("pandoc".into()).to_string(),
            "external tool not found: pandoc"
        );
        assert_eq!(
            OfficeError::InstallConsentRequired { current_version: None }.to_string(),
            "officecli installation requires user consent"
        );
        assert_eq!(
            OfficeError::UpdateConsentRequired {
                current_version: "1.0.1".into()
            }
            .to_string(),
            "officecli update requires user consent (installed 1.0.1)"
        );
        assert_eq!(
            OfficeError::InstallVerificationFailed("mismatch".into()).to_string(),
            "officecli install verification failed: mismatch"
        );
        assert_eq!(
            OfficeError::InstallDownloadFailed("timeout".into()).to_string(),
            "officecli download failed: timeout"
        );
        assert_eq!(
            OfficeError::InstallWriteFailed("denied".into()).to_string(),
            "officecli write failed: denied"
        );
        assert_eq!(
            OfficeError::UnsupportedPlatform("linux/riscv64".into()).to_string(),
            "officecli automatic installation is not supported on this platform: linux/riscv64"
        );
    }
}
