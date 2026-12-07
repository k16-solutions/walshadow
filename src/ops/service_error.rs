//! The refusal tenant and config mutations return, to the HTTP API and the
//! control socket alike

/// A refusal, shaped for the HTTP API and the control socket alike
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl ServiceError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        crate::ops::api::errors::check(code, status);
        Self {
            status,
            code,
            message: crate::ops::redact::redact_text(&message.into()),
        }
    }

    pub(crate) fn internal(e: impl std::fmt::Display) -> Self {
        Self::new(500, "internal", format!("{e:#}"))
    }
}

impl std::fmt::Display for ServiceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ServiceError {}

pub type ServiceResult<T> = std::result::Result<T, ServiceError>;
