use std::sync::Arc;
use std::time::SystemTime;
use axum::extract::{FromRequest, FromRequestParts, Query, Request};
use axum::extract::State;
use axum::http::request::Parts;
use axum::http::{header, StatusCode};
use axum::Json;
use axum::response::IntoResponse;
use serde::{Deserialize, Serialize};
use uuid::Bytes;
use crate::demographics::Demographics;
use crate::queue::{JobStatus, Queue};

pub struct AppConfig {
    pub auth_id: String,
    pub run_manifold: Box<dyn Fn(Demographics) -> Result<Vec<u8>, String> + Send + Sync>,
    pub run_universal_fig: Box<dyn Fn(Vec<u8>) -> Result<Vec<u8>, String> + Send + Sync>,
    pub run_universal_data: Box<dyn Fn(Vec<u8>) -> Result<String, String> + Send + Sync>,
}

#[derive(Debug, Clone)]
pub enum ResultType {
    ManifoldResult(Result<Vec<u8>, String>),
    UniversalSoftwareFigure(Result<Vec<u8>, String>),
    UniversalSoftwareData(Result<String, String>),
}

pub type AppState = (Queue<ResultType>, Arc<AppConfig>);

#[derive(Serialize, Deserialize)]
pub struct ContainsQueueId {
    id: String
}
pub async fn request_manifold_regression(
    State((queue, state)): State<AppState>,
    Json(demographics): Json<Demographics>
) -> Json<ContainsQueueId> {
    let uuid = queue.queue_job(Box::new(move || {
        ResultType::ManifoldResult((state.run_manifold)(demographics))
    })).await;
    Json(ContainsQueueId {id: hex::encode(uuid)})
}

pub async fn request_universal_software_fig(
    State((queue, state)): State<AppState>,
    UuidBytes(uuid): UuidBytes
) -> (StatusCode, Json<ContainsQueueId>) {
    if let Some(ResultType::ManifoldResult(Ok(ply))) = queue.get_result(&uuid).await {
        let uuid = queue.queue_job(Box::new(move || {
            ResultType::UniversalSoftwareFigure((state.run_universal_fig)(ply))
        })).await;
        (StatusCode::OK, Json(ContainsQueueId {id: hex::encode(uuid)}))
    } else {
        (StatusCode::GONE, Json(ContainsQueueId {id: "".to_string()}))
    }
}

pub async fn request_universal_software_data(
    State((queue, state)): State<AppState>,
    UuidBytes(uuid): UuidBytes
) -> (StatusCode, Json<ContainsQueueId>) {
    if let Some(ResultType::ManifoldResult(Ok(ply))) = queue.get_result(&uuid).await {
        let uuid = queue.queue_job(Box::new(move || {
            ResultType::UniversalSoftwareData((state.run_universal_data)(ply))
        })).await;
        (StatusCode::OK, Json(ContainsQueueId {id: hex::encode(uuid)}))
    } else {
        (StatusCode::GONE, Json(ContainsQueueId {id: "".to_string()}))
    }
}

pub struct UuidBytes(pub Bytes);

impl<S> FromRequestParts<S> for UuidBytes where S: Send + Sync {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Query(ContainsQueueId { id }) = Query::<ContainsQueueId>::from_request_parts(parts, state)
            .await
            .map_err(|_| StatusCode::BAD_REQUEST)?;

        let decoded = hex::decode(&id)
            .map_err(|_| StatusCode::BAD_REQUEST)?;

        let uuid: [u8; 16] = decoded
            .as_slice()
            .try_into()
            .map_err(|_| StatusCode::BAD_REQUEST)?;

        Ok(UuidBytes(uuid))
    }
}



#[derive(Serialize, Deserialize)]
#[serde(tag="type", rename_all = "snake_case")]
pub enum ProgressResult {
    InQueue {pos: u64},
    Expired,
    Processing,
    Complete
}
pub async fn get_progress(
    State((queue, _)): State<AppState>,
    UuidBytes(uuid): UuidBytes,
) -> Json<ProgressResult> {
    Json(match queue.get_job_status(&uuid).await {
        JobStatus::InQueue(pos) => ProgressResult::InQueue{pos},
        JobStatus::Expired => ProgressResult::Expired,
        JobStatus::Processing => ProgressResult::Processing,
        JobStatus::Complete => ProgressResult::Complete,
    })
}

pub async fn get_manifold(
    State((queue, _)): State<AppState>,
    UuidBytes(uuid): UuidBytes,
) -> (StatusCode, Vec<u8>) {
    match queue.get_result(&uuid).await {
        Some(ResultType::ManifoldResult(Ok(result))) => (StatusCode::OK, result),
        Some(ResultType::ManifoldResult(Err(err))) => (StatusCode::INTERNAL_SERVER_ERROR, err.into()),
        Some(_) => (StatusCode::NOT_ACCEPTABLE, Vec::new()),
        None => (StatusCode::NOT_FOUND, Vec::new()),
    }
}

pub async fn get_universal_fig(
    State((queue, _)): State<AppState>,
    UuidBytes(uuid): UuidBytes,
) -> (StatusCode, impl IntoResponse) {
    match queue.get_result(&uuid).await {
        Some(ResultType::UniversalSoftwareFigure(Ok(result))) => (StatusCode::OK, ([(header::CONTENT_TYPE, "image/png")], result)),
        Some(ResultType::UniversalSoftwareFigure(Err(err))) => (StatusCode::INTERNAL_SERVER_ERROR, ([(header::CONTENT_TYPE, "text/plain")], err.into())),
        Some(_) => (StatusCode::NOT_ACCEPTABLE, ([(header::CONTENT_TYPE, "text/plain")], Vec::new())),
        None => (StatusCode::NOT_FOUND, ([(header::CONTENT_TYPE, "text/plain")], Vec::new())),
    }
}

pub async fn get_universal_data(
    State((queue, _)): State<AppState>,
    UuidBytes(uuid): UuidBytes,
) -> (StatusCode, impl IntoResponse) {
    match queue.get_result(&uuid).await {
        Some(ResultType::UniversalSoftwareData(Ok(result))) => (StatusCode::OK, ([(header::CONTENT_TYPE, "application/json")], result)),
        Some(ResultType::UniversalSoftwareData(Err(err))) => (StatusCode::INTERNAL_SERVER_ERROR, ([(header::CONTENT_TYPE, "text/plain")], err.into())),
        Some(_) => (StatusCode::NOT_ACCEPTABLE, ([(header::CONTENT_TYPE, "text/plain")], String::new())),
        None => (StatusCode::NOT_FOUND, ([(header::CONTENT_TYPE, "text/plain")], String::new())),
    }
}

#[derive(Deserialize)]
pub struct ContainsAuthId {
    auth_id: String,
}
#[derive(Serialize)]
pub struct TimeStat {
    enqueued: u64,
    started: u64,
    completed: u64,
}
pub async fn get_statistics(
    State((queue, cfg)): State<AppState>,
    Query(ContainsAuthId {auth_id}): Query<ContainsAuthId>,
) -> (StatusCode, Json<Vec<TimeStat>>) {
    // too lazy for proper auth for something this trivial (time stats don't matter)
    if auth_id != cfg.auth_id {
        return (StatusCode::UNAUTHORIZED, Json(vec![]));
    }

    let list = queue.get_processing_stats().await.into_iter().map(|stat| TimeStat {
        enqueued: stat.enqueued.duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64,
        started: stat.started.duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64,
        completed: stat.completed.duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() as u64,
    }).collect();

    (StatusCode::OK, Json(list))
}