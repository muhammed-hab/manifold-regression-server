use std::sync::atomic::AtomicU64;
use tokio::sync::Mutex;
use std::sync::atomic;
use std::cmp::max;

/// A struct which uses tickets to manage the place in queue.
/// The ticket system should give a new ticket number whenever a task is submitted, and it can be
/// used to determine the position in the queue by subtracting the highest processing ticket from it.
///
/// # Important
/// Tasks must be processed in the order their ticket is requested.
/// It is considered a logic error for a ticket with a higher number to be processed before a ticket
/// with a lower number, and will result in it appearing that the lower number ticket is processing
/// even if it is still in the queue.
#[derive(Debug, Default)]
pub struct TicketManager {
    /// Contains the highest ticket number which is being processed by a thread.
    processing_ticket: AtomicU64,

    /// Contains the last ticket number which has been assigned (and the next ticket should be +1)
    highest_assigned_ticket: Mutex<u64>,
}

/// Contains a ticket number along with private extra information, which prevents new tickets from
/// being assigned until this NextTicket is dropped.
pub struct NextTicket<T>(u64, T);

impl<T> NextTicket<T> {
    /// Returns the ticket number held by this NextTicket.
    pub fn ticket(&self) -> u64 {
        self.0
    }
}

impl TicketManager {
    /// Informs the ticket manager that this ticket is now out of the queue and being processed
    pub fn processing_ticket(&self, ticket: u64) {
        let _ = self.processing_ticket.fetch_update(atomic::Ordering::Relaxed, atomic::Ordering::Relaxed, |curr| Some(max(curr, ticket)));
    }

    /// Returns the current position in the queue of the ticket, or None if it should be processing by now.
    pub fn get_queue_position(&self, ticket: u64) -> TicketPosition {
        let highest = self.processing_ticket.load(atomic::Ordering::Relaxed);

        if highest >= ticket {
            TicketPosition::Processing
        } else {
            TicketPosition::Queued(ticket - highest)
        }
    }

    /// Returns a NextTicket object containing a new ticket number for a new queue entry at the end.
    /// The [NextTicket] prevents new tickets from being assigned until it is dropped.
    pub async fn get_next_ticket(&self) -> NextTicket<tokio::sync::MutexGuard<u64>> {
        let mut highest = self.highest_assigned_ticket.lock().await;
        *highest += 1;
        NextTicket(*highest, highest)
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum TicketPosition {
    /// A ticket which is in the queue and its position. 1 is the front of the queue.
    Queued(u64),
    /// A ticket which has left the queue
    Processing
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::task;
    use tokio::time::{sleep, Duration};
    use std::sync::Arc;
    use std::time::Instant;

    #[tokio::test]
    async fn test_sequential_ticket_assignment_respects_mutex() {
        let manager = TicketManager::default();

        let ticket1 = manager.get_next_ticket().await;
        assert_eq!(ticket1.ticket(), 1);
        drop(ticket1); // release lock

        let ticket2 = manager.get_next_ticket().await;
        assert_eq!(ticket2.ticket(), 2);
        drop(ticket2);

        let ticket3 = manager.get_next_ticket().await;
        assert_eq!(ticket3.ticket(), 3);
        drop(ticket3);
    }

    #[tokio::test]
    async fn test_queue_position_before_and_after_processing() {
        let manager = TicketManager::default();

        let ticket1 = manager.get_next_ticket().await;
        let ticket_num1 = ticket1.ticket();
        drop(ticket1);

        let ticket2 = manager.get_next_ticket().await;
        let ticket_num2 = ticket2.ticket();
        drop(ticket2);

        assert_eq!(manager.get_queue_position(ticket_num1), TicketPosition::Queued(1));
        assert_eq!(manager.get_queue_position(ticket_num2), TicketPosition::Queued(2));

        manager.processing_ticket(ticket_num1);
        assert_eq!(manager.get_queue_position(ticket_num1), TicketPosition::Processing);
        assert_eq!(manager.get_queue_position(ticket_num2), TicketPosition::Queued(1));

        manager.processing_ticket(ticket_num2);
        assert_eq!(manager.get_queue_position(ticket_num2), TicketPosition::Processing);
    }

    #[tokio::test]
    async fn test_processing_ticket_never_goes_backwards() {
        let manager = TicketManager::default();

        let t1 = manager.get_next_ticket().await;
        let ticket1 = t1.ticket();
        drop(t1);

        let t2 = manager.get_next_ticket().await;
        let ticket2 = t2.ticket();
        drop(t2);

        manager.processing_ticket(ticket2); // higher ticket first
        manager.processing_ticket(ticket1); // this should be ignored

        let highest = manager.processing_ticket.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(highest, ticket2);
    }

    #[tokio::test]
    async fn test_concurrent_ticket_assignment_blocks_until_previous_is_dropped() {
        let manager = Arc::new(TicketManager::default());

        // Task 1 holds the ticket for 200ms
        let m1 = manager.clone();
        let handle1 = task::spawn(async move {
            let ticket = m1.get_next_ticket().await;
            sleep(Duration::from_millis(200)).await;
            ticket.ticket()
        });

        // Task 2 should block until Task 1 releases the ticket
        let m2 = manager.clone();
        let handle2 = task::spawn(async move {
            let start = Instant::now();
            let ticket = m2.get_next_ticket().await;
            let elapsed = start.elapsed();
            (ticket.ticket(), elapsed)
        });

        let t1 = handle1.await.unwrap();
        let (t2, elapsed2) = handle2.await.unwrap();

        assert_eq!(t1, 1);
        assert_eq!(t2, 2);
        assert!(elapsed2 >= Duration::from_millis(200), "Ticket assignment was not blocked");
    }

    #[tokio::test]
    async fn test_multiple_concurrent_ticket_assignments_are_serialized() {
        let manager = Arc::new(TicketManager::default());

        let mut handles = vec![];

        for _ in 0..5 {
            let m = manager.clone();
            handles.push(task::spawn(async move {
                let ticket = m.get_next_ticket().await;
                sleep(Duration::from_millis(50)).await;
                ticket.ticket()
            }));
        }

        let results = futures::future::join_all(handles).await;
        let mut tickets: Vec<u64> = results.into_iter().map(|res| res.unwrap()).collect();
        tickets.sort();

        assert_eq!(tickets, vec![1, 2, 3, 4, 5]);
    }

    #[tokio::test]
    async fn test_get_queue_position_with_no_processing() {
        let manager = TicketManager::default();

        let t = manager.get_next_ticket().await;
        let ticket_num = t.ticket();
        drop(t);

        assert_eq!(manager.get_queue_position(ticket_num), TicketPosition::Queued(1));
    }

    #[tokio::test]
    async fn test_ticket_guard_blocks_next_ticket() {
        let manager = Arc::new(TicketManager::default());

        let ticket1 = manager.get_next_ticket().await;
        let m2 = manager.clone();

        let fut = task::spawn(async move {
            m2.get_next_ticket().await.ticket()
        });

        // Give some time for the second task to attempt lock
        sleep(Duration::from_millis(50)).await;
        assert!(!fut.is_finished(), "get_next_ticket() did not block as expected");

        drop(ticket1);

        let ticket2 = fut.await.unwrap();
        assert_eq!(ticket2, 2);
    }

    #[tokio::test]
    async fn test_concurrent_processing_updates() {
        let manager = Arc::new(TicketManager::default());

        // Assign 100 tickets
        let mut tickets = vec![];
        for _ in 0..100 {
            let ticket = manager.get_next_ticket().await;
            tickets.push(ticket.ticket());
            drop(ticket);
        }

        // Process tickets concurrently in random order
        let handles: Vec<_> = tickets.clone().into_iter().map(|ticket_num| {
            let m = manager.clone();
            task::spawn(async move {
                sleep(Duration::from_millis(rand::random::<u8>() as u64)).await;
                m.processing_ticket(ticket_num);
                ticket_num
            })
        }).collect();

        let results = futures::future::join_all(handles).await;

        // Final processing ticket should be the max (100)
        let highest = manager.processing_ticket.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(highest, 100);

        for res in results {
            let t = res.unwrap();
            assert_eq!(manager.get_queue_position(t), TicketPosition::Processing);
        }
    }
}
