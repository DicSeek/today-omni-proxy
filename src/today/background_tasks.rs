use std::{future::Future, sync::Mutex};

use tokio::task::JoinSet;

pub(super) struct BackgroundTasks(Mutex<Option<JoinSet<()>>>);

impl Default for BackgroundTasks {
    fn default() -> Self {
        Self(Mutex::new(Some(JoinSet::new())))
    }
}

impl BackgroundTasks {
    pub(super) fn spawn(&self, task: impl Future<Output = ()> + Send + 'static) {
        if let Some(tasks) = self.0.lock().unwrap().as_mut() {
            while let Some(result) = tasks.try_join_next() {
                if let Err(error) = result
                    && error.is_panic()
                {
                    tracing::error!("background task panicked");
                }
            }
            tasks.spawn(task);
        }
    }

    pub(super) async fn shutdown(&self) {
        let tasks = self.0.lock().unwrap().take();
        if let Some(mut tasks) = tasks {
            tasks.shutdown().await;
        }
    }
}
