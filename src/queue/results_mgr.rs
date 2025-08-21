use std::time::{Duration, SystemTime};
use uuid::Bytes;
use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap};

#[derive(Debug)]
struct CompletionTime(SystemTime, Bytes);
impl PartialEq for CompletionTime {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for CompletionTime {}
impl PartialOrd for CompletionTime {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.0.partial_cmp(&other.0)
    }
}
impl Ord for CompletionTime {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp(&other.0)
    }
}

pub struct ResultsMgr<T> {
    files: HashMap<Bytes, T>,
    file_completion_times: BinaryHeap<Reverse<CompletionTime>>,

    keep_results_for: Duration,
}

/// Manages the storage of results and deletion once they expire.
impl<T> ResultsMgr<T> {
    /// Creates a new ResultsData.
    ///
    /// # Parameters
    ///
    ///  - keep_results_for: How much time a file should be kept for before it is deleted.
    /// Note that deletion checks are done after a new file is inserted, so the file may be kept for
    /// longer than this time.
    pub fn new(keep_results_for: Duration) -> ResultsMgr<T> {
        Self {
            files: Default::default(),
            file_completion_times: Default::default(),
            keep_results_for,
        }
    }

    /// Inserts the following result and deletes expired results.
    pub fn insert_result(&mut self, id: Bytes, result: T) {
        self.insert_result_at(id, result, SystemTime::now());
    }

    /// Inserts the following result at the specific time and deletes the results which would be
    /// expired at this specific time.
    fn insert_result_at(&mut self, id: Bytes, result: T, now: SystemTime) {
        self.files.insert(id, result);
        self.file_completion_times.push(Reverse(CompletionTime(now, id)));

        while matches!(self.file_completion_times.peek(), Some(Reverse(CompletionTime(time, _))) if now.duration_since(*time).expect("time went backwards") > self.keep_results_for) {
            let to_remove = self.file_completion_times.pop().unwrap().0.1;
            self.files.remove(&to_remove);
        }
    }

    /// Retrieves a result if it exists.
    pub fn get_result(&self, id: &Bytes) -> Option<&T> {
        self.files.get(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    fn generate_uuid_bytes() -> Bytes {
        *Uuid::new_v4().as_bytes()
    }

    #[test]
    fn test_multiple_results_stored_and_retrieved() {
        let mut mgr = ResultsMgr::new(Duration::from_secs(60));

        let id1 = generate_uuid_bytes();
        let id2 = generate_uuid_bytes();
        let id3 = generate_uuid_bytes();

        mgr.insert_result_at(id1, "Result1".to_string(), SystemTime::UNIX_EPOCH + Duration::from_secs(1000));
        mgr.insert_result_at(id2, "Result2".to_string(), SystemTime::UNIX_EPOCH + Duration::from_secs(1005));
        mgr.insert_result_at(id3, "Result3".to_string(), SystemTime::UNIX_EPOCH + Duration::from_secs(1010));

        assert_eq!(mgr.get_result(&id1), Some(&"Result1".to_string()));
        assert_eq!(mgr.get_result(&id2), Some(&"Result2".to_string()));
        assert_eq!(mgr.get_result(&id3), Some(&"Result3".to_string()));
    }

    #[test]
    fn test_result_expiration() {
        let mut mgr = ResultsMgr::new(Duration::from_secs(10));
        let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);

        let id1 = generate_uuid_bytes();
        mgr.insert_result_at(id1, "First".to_string(), base_time);

        let id2 = generate_uuid_bytes();
        mgr.insert_result_at(id2, "Second".to_string(), base_time + Duration::from_secs(5));

        assert!(mgr.get_result(&id1).is_some());
        assert!(mgr.get_result(&id2).is_some());

        let id3 = generate_uuid_bytes();
        mgr.insert_result_at(id3, "Third".to_string(), base_time + Duration::from_secs(14));

        assert!(mgr.get_result(&id1).is_none(), "id1 should be expired");
        assert!(mgr.get_result(&id2).is_some(), "id2 should still exist");
        assert!(mgr.get_result(&id3).is_some(), "id3 was just added");
    }

    #[test]
    fn test_no_expiration_if_time_has_not_passed() {
        let mut mgr = ResultsMgr::new(Duration::from_secs(60));
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1234);

        let id = generate_uuid_bytes();
        mgr.insert_result_at(id, "StillFresh".to_string(), now);

        assert_eq!(mgr.get_result(&id), Some(&"StillFresh".to_string()));
    }

    #[test]
    fn test_multiple_expired_results() {
        let mut mgr = ResultsMgr::new(Duration::from_secs(5));
        let base_time = SystemTime::UNIX_EPOCH + Duration::from_secs(1000);

        let id1 = generate_uuid_bytes();
        mgr.insert_result_at(id1, "Result1".to_string(), base_time);

        let id2 = generate_uuid_bytes();
        mgr.insert_result_at(id2, "Result2".to_string(), base_time + Duration::from_secs(2));

        let id3 = generate_uuid_bytes();
        mgr.insert_result_at(id3, "Result3".to_string(), base_time + Duration::from_secs(4));

        assert!(mgr.get_result(&id1).is_some());
        assert!(mgr.get_result(&id2).is_some());
        assert!(mgr.get_result(&id3).is_some());

        let id4 = generate_uuid_bytes();
        mgr.insert_result_at(id4, "Result4".to_string(), base_time + Duration::from_secs(15));

        assert!(mgr.get_result(&id1).is_none(), "id1 should be expired");
        assert!(mgr.get_result(&id2).is_none(), "id2 should be expired");
        assert!(mgr.get_result(&id3).is_none(), "id3 should be expired");
        assert!(mgr.get_result(&id4).is_some(), "id4 should be present");
    }
}
