use std::sync::Arc;
use std::time::SystemTime;
use axum::extract::{FromRequest, FromRequestParts, Query, Request};
use axum::extract::State;
use axum::http::request::Parts;
use axum::http::StatusCode;
use axum::Json;
use serde::{Deserialize, Serialize};
use uuid::Bytes;
use crate::demographics::Demographics;
use crate::queue::{JobStatus, ManifoldRegressionQueue};

#[derive(Debug, Clone)]
pub struct AppConfig {
    pub auth_id: String
}

pub type AppState = (ManifoldRegressionQueue, Arc<AppConfig>);

#[derive(Serialize, Deserialize)]
pub struct ContainsQueueId {
    id: String
}
pub async fn request_manifold_regression(
    State((queue, _)): State<AppState>,
    Json(demographics): Json<Demographics>
) -> Json<ContainsQueueId> {
    let uuid = queue.queue_job(demographics).await;
    Json(ContainsQueueId {id: hex::encode(uuid)})
}

pub struct UuidBytes(pub Bytes);

/*impl<B> FromRequest<B> for UuidBytes
where
    B: Send + Sync,
    Json<ContainsQueueId>: FromRequest<B>,
{
    type Rejection = StatusCode;

    async fn from_request(req: Request, state: &B) -> Result<Self, Self::Rejection> {
        let Json(ContainsQueueId { id }) = Json::<ContainsQueueId>::from_request(req, state)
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
}*/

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
        Some(Ok(result)) => (StatusCode::OK, result),
        Some(Err(err)) => (StatusCode::INTERNAL_SERVER_ERROR, err.into()),
        None => (StatusCode::NOT_FOUND, Vec::new()),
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