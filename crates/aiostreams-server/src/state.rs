use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::{DateTime, Utc};
use serde::Serialize;

use aiostreams_core::{ApiError, Database, ErrorCode};

#[derive(Clone)]
pub struct AppState {
    pub db: Database,
    pub http: reqwest::Client,
    pub started_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiResponse<T: Serialize> {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiErrorBody>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiErrorBody {
    pub code: ErrorCode,
    pub message: String,
}

impl<T: Serialize> ApiResponse<T> {
    pub fn ok(data: T) -> Json<Self> {
        Json(Self {
            success: true,
            detail: None,
            data: Some(data),
            error: None,
        })
    }

    pub fn ok_detail(detail: impl Into<String>, data: Option<T>) -> Json<Self> {
        Json(Self {
            success: true,
            detail: Some(detail.into()),
            data,
            error: None,
        })
    }
}

pub struct ServerError(pub ApiError);

impl From<ApiError> for ServerError {
    fn from(value: ApiError) -> Self {
        Self(value)
    }
}

impl IntoResponse for ServerError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.0.status_code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let body = ApiResponse::<serde_json::Value> {
            success: false,
            detail: Some(self.0.message.clone()),
            data: None,
            error: Some(ApiErrorBody {
                code: self.0.code,
                message: self.0.message,
            }),
        };
        (status, Json(body)).into_response()
    }
}
