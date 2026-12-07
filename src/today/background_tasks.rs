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
            while tasks.try_join_next().is_some() {}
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
