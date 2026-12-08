//! k16 fork: per-tenant child scopes attached to `task_scope`, so detaching a
//! tenant ends only its tasks while closing the session scope ends and joins
//! every tenant's tasks before shadow shutdown. See FORK.md.

use super::*;

impl TaskScope {
    /// Child scope cancelled when either it or its parent closes, while the
    /// parent waits for this scope's tasks to finish
    pub fn child(&self) -> Self {
        Self {
            tracker: TaskTracker::new(),
            cancel: self.cancel.child_token(),
            parent: Some(self.tracker.clone()),
        }
    }

    pub(crate) fn cancel(&self) {
        self.cancel.cancel();
        self.tracker.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{Notify, oneshot};

    #[tokio::test]
    async fn closing_one_child_leaves_sibling_running_and_parent_waits_for_all() {
        let parent = TaskScope::default();
        let first = parent.child();
        let second = parent.child();
        let first_started = Arc::new(Notify::new());
        let s1 = first_started.clone();
        first.spawn(std::future::poll_fn(move |_| {
            s1.notify_one();
            std::task::Poll::Pending
        }));
        let second_started = Arc::new(Notify::new());
        let s2 = second_started.clone();
        second.spawn(std::future::poll_fn(move |_| {
            s2.notify_one();
            std::task::Poll::Pending
        }));
        first_started.notified().await;
        second_started.notified().await;
        assert!(!parent.is_empty());

        first.close().await;
        assert!(first.is_empty());
        assert_eq!(Arc::strong_count(&first_started), 1);
        assert!(!second.is_empty());
        assert!(!parent.is_empty());

        second.cancel();
        let (late, result) = oneshot::channel();
        second.spawn(async move { late.send(()).unwrap() });
        tokio::time::timeout(Duration::from_secs(1), parent.close())
            .await
            .unwrap();
        assert!(parent.is_empty());
        assert!(second.is_empty());
        assert_eq!(Arc::strong_count(&second_started), 1);
        assert!(result.await.is_err());
    }
}
