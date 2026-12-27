use serde::Serialize;
use thiserror::Error;

/// Canonical API error codes matching AIOStreams v2.39.3.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    UserAlreadyExists,
    UserInvalidDetails,
    UserInvalidConfig,
    UserNewPasswordTooShort,
    UserNewPasswordTooSimple,
    AddonPasswordInvalid,
    ParentConfigSelfReference,
    ParentConfigUnavailable,
    DatabaseError,
    EncryptionError,
    FormatInvalidFormatter,
    FormatInvalidStream,
    FormatError,
    MissingRequiredFields,
    InternalServerError,
    UpstreamError,
    MethodNotAllowed,
    RateLimitExceeded,
    BadRequest,
    NotFound,
    Unauthorized,
    Forbidden,
}

impl ErrorCode {
    pub fn status_code(self) -> u16 {
        match self {
            Self::MissingRequiredFields
            | Self::UserInvalidDetails
            | Self::UserInvalidConfig
            | Self::UserNewPasswordTooShort
            | Self::UserNewPasswordTooSimple
            | Self::ParentConfigSelfReference
            | Self::ParentConfigUnavailable
            | Self::FormatInvalidFormatter
            | Self::FormatInvalidStream
            | Self::BadRequest => 400,
            Self::AddonPasswordInvalid | Self::Unauthorized => 401,
            Self::Forbidden => 403,
            Self::NotFound => 404,
            Self::MethodNotAllowed => 405,
            Self::UserAlreadyExists => 409,
            Self::RateLimitExceeded => 429,
            Self::UpstreamError => 502,
            Self::DatabaseError
            | Self::EncryptionError
            | Self::FormatError
            | Self::InternalServerError => 500,
        }
    }

    pub fn default_message(self) -> &'static str {
        match self {
            Self::MissingRequiredFields => "Required fields are missing",
            Self::UserAlreadyExists => "User already exists",
            Self::UserInvalidDetails => "Invalid UUID or password",
            Self::UserInvalidConfig => "The config for this user is invalid",
            Self::UserNewPasswordTooShort => "New password is too short",
            Self::UserNewPasswordTooSimple => "New password is too simple",
            Self::AddonPasswordInvalid => "Invalid addon password",
            Self::ParentConfigSelfReference => "A config cannot inherit from itself",
            Self::ParentConfigUnavailable => "The parent config could not be loaded",
            Self::DatabaseError => "A database error occurred",
            Self::EncryptionError => "An error occurred in the encryption service",
            Self::FormatInvalidFormatter => "Invalid formatter",
            Self::FormatInvalidStream => "Invalid stream",
            Self::FormatError => "An error occurred while formatting the stream",
            Self::InternalServerError => "An unexpected error occurred",
            Self::UpstreamError => "The service behind this request failed",
            Self::MethodNotAllowed => "Method not allowed",
            Self::RateLimitExceeded => "Too many requests from this IP, please try again later.",
            Self::BadRequest => "Bad request",
            Self::NotFound => "Not found",
            Self::Unauthorized => "Unauthorized",
            Self::Forbidden => "Forbidden",
        }
    }
}

/// Structured API error returned by core services and HTTP handlers.
#[derive(Debug, Error)]
#[error("{message}")]
pub struct ApiError {
    pub code: ErrorCode,
    pub status_code: u16,
    pub message: String,
}

impl ApiError {
    pub fn new(code: ErrorCode) -> Self {
        Self {
            code,
            status_code: code.status_code(),
            message: code.default_message().to_string(),
        }
    }

    pub fn with_message(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            status_code: code.status_code(),
            message: message.into(),
        }
    }

    pub fn with_status(code: ErrorCode, status_code: u16, message: impl Into<String>) -> Self {
        Self {
            code,
            status_code,
            message: message.into(),
        }
    }
}
