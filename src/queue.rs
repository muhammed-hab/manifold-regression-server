use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use circular_queue::CircularQueue;
use serde::{Deserialize, Serialize};
use threadpool::ThreadPool;
use tokio::sync::{Mutex, RwLock};
use uuid::{Bytes, Uuid};
use results_mgr::ResultsMgr;
use ticket_mgr::{TicketManager, TicketPosition};
use crate::demographics::Demographics;

mod results_mgr;
mod ticket_mgr;

pub type ManifoldResult = Result<Vec<u8>, String>;

#[derive(Debug, Serialize, Deserialize, Clone, Copy)]
pub struct QueueTimeStat {
    pub id: Bytes,
    pub enqueued: SystemTime,
    pub started: SystemTime,
    pub completed: SystemTime
}

pub type RunManifoldRegression = dyn Fn(Demographics) -> ManifoldResult + Sync + Send;
struct ManifoldRegressionQueueInner {
    /// Contains the files which have been completed.
    results: RwLock<ResultsMgr<ManifoldResult>>,

    /// Contains a list of files which are actively being processed by a thread
    processing_files: RwLock<HashSet<Bytes>>,

    /// Manages ticket numbers for queue positions
    ticket_mgr: TicketManager,

    /// find the ticket number from UUID
    ticket_ids: RwLock<HashMap<Bytes, u64>>,

    run_stats: Mutex<CircularQueue<QueueTimeStat>>,

    pool: ThreadPool,

    run_manifold_regression: Box<RunManifoldRegression>,
}

#[derive(Debug, Clone)]
pub enum JobStatus {
    /// Job is in the queue at this position, where 1 is up next.
    InQueue(u64),
    /// Job has finished but been deleted as it is too old.
    Expired,
    /// Currently working on job
    Processing,
    /// Can request result
    Complete,
}
#[derive(Clone)]
pub struct ManifoldRegressionQueue(Arc<ManifoldRegressionQueueInner>);
impl ManifoldRegressionQueue {
    /// Creates a manifold regression queue manager.
    /// 
    /// # Parameters
    /// 
    /// - run_manifold_regression: a function which will take demographics and produce results
    /// - num_threads: the number of threads to call run_manifold_regression with
    /// - keep_results_for: the time to keep results before clearing from memory
    /// - keep_n_stats: keep the last n [QueueTimeStat] for requests.
    pub fn new(run_manifold_regression: Box<RunManifoldRegression>,
               num_threads: usize,
               keep_results_for: Duration,
               keep_n_stats: usize) -> Self {
        Self(
            ManifoldRegressionQueueInner {
                run_manifold_regression,
                results: RwLock::new(ResultsMgr::new(keep_results_for)),
                processing_files: Default::default(),
                ticket_mgr: Default::default(),
                run_stats: Mutex::new(CircularQueue::with_capacity(keep_n_stats)),
                pool: ThreadPool::new(num_threads),
                ticket_ids: Default::default(),
            }.into()
        )
    }

    pub async fn get_job_status(&self, id: &Bytes) -> JobStatus {
        match self.0.ticket_ids.read().await.get(id).copied() {
            None => self.is_job_processing_or_complete(id).await,
            Some(ticket_num) => match self.0.ticket_mgr.get_queue_position(ticket_num) {
                TicketPosition::Queued(queue_pos) => JobStatus::InQueue(queue_pos),
                TicketPosition::Processing => self.is_job_processing_or_complete(id).await,
            }
        }
    }
    async fn is_job_processing_or_complete(&self, id: &Bytes) -> JobStatus {
        if self.0.processing_files.read().await.contains(id) {
            JobStatus::Processing
        } else {
            match self.0.results.read().await.get_result(id) {
                None => JobStatus::Expired,
                Some(_) => JobStatus::Complete
            }
        }
    }
    
    pub async fn get_result(&self, id: &Bytes) -> Option<ManifoldResult> {
        self.0.results.read().await.get_result(id).cloned()
    }
    
    pub async fn get_processing_stats(&self) -> Vec<QueueTimeStat> {
        self.0.run_stats.lock().await.iter().copied().collect()
    }

    pub async fn queue_job(&self, demographics: Demographics) -> Bytes {
        let uuid = Uuid::new_v4().into_bytes();
        let self_ref = self.clone();
        let enqueued = SystemTime::now();
        
        // this value needs to stay alive until the method ends to prevent other tickets from being
        // generated (as there could be a situation where the thread is preempted after a ticket
        // is generated but before submitting to the pool, and another ticket is generated and 
        // submitted, and now the queue system is invalid.
        let ticket = self.0.ticket_mgr.get_next_ticket().await;
        let ticket_num = ticket.ticket();
        self.0.ticket_ids.write().await.insert(uuid, ticket_num);
        
        self.0.pool.execute(move || {
            self_ref.0.ticket_mgr.processing_ticket(ticket_num);
            self_ref.0.processing_files.blocking_write().insert(uuid);
            self_ref.0.ticket_ids.blocking_write().remove(&uuid);

            let started = SystemTime::now();
            let result = (*self_ref.0.run_manifold_regression)(demographics);
            let completed = SystemTime::now();
            
            self_ref.0.processing_files.blocking_write().remove(&uuid);
            self_ref.0.results.blocking_write().insert_result(uuid, result);
            self_ref.0.run_stats.blocking_lock().push(QueueTimeStat {
                id: uuid,
                enqueued,
                started,
                completed,
            });
        });

        uuid
    }
}
