use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;

/// Runtime state of a sandbox container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SandboxState {
    Starting,
    Ready,
    Executing,
    Stopped,
    Error,
}

impl SandboxState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Ready => "idle",
            Self::Executing => "running",
            Self::Stopped => "stopped",
            Self::Error => "error",
        }
    }
}

/// Tracks a live sandbox container.
#[derive(Debug, Clone)]
pub struct SandboxEntry {
    pub sandbox_id: String,
    pub container_id: String,
    pub template_id: String,
    pub session_id: String,
    pub state: SandboxState,
    pub created_at_ms: i64,
    pub last_exec_at_ms: i64,
    pub exec_count: i32,
    pub host_socket_dir: String,
}

impl SandboxEntry {
    pub fn new(
        sandbox_id: String,
        container_id: String,
        template_id: String,
        session_id: String,
        host_socket_dir: String,
    ) -> Self {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        Self {
            sandbox_id,
            container_id,
            template_id,
            session_id,
            state: SandboxState::Starting,
            created_at_ms: now_ms,
            last_exec_at_ms: 0,
            exec_count: 0,
            host_socket_dir,
        }
    }

    /// Path to the agent socket on the host side.
    pub fn agent_socket_path(&self) -> String {
        format!("{}/agent.sock", self.host_socket_dir)
    }
}

/// Thread-safe map of active sandboxes.
#[derive(Clone)]
pub struct StateMap {
    inner: Arc<RwLock<HashMap<String, SandboxEntry>>>,
}

impl StateMap {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn insert(&self, entry: SandboxEntry) {
        let id = entry.sandbox_id.clone();
        self.inner.write().await.insert(id, entry);
    }

    pub async fn get(&self, sandbox_id: &str) -> Option<SandboxEntry> {
        self.inner.read().await.get(sandbox_id).cloned()
    }

    pub async fn remove(&self, sandbox_id: &str) -> Option<SandboxEntry> {
        self.inner.write().await.remove(sandbox_id)
    }

    pub async fn set_state(&self, sandbox_id: &str, state: SandboxState) {
        if let Some(entry) = self.inner.write().await.get_mut(sandbox_id) {
            entry.state = state;
        }
    }

    pub async fn mark_exec_start(&self, sandbox_id: &str) {
        if let Some(entry) = self.inner.write().await.get_mut(sandbox_id) {
            entry.state = SandboxState::Executing;
            entry.last_exec_at_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            entry.exec_count += 1;
        }
    }

    pub async fn mark_exec_done(&self, sandbox_id: &str) {
        if let Some(entry) = self.inner.write().await.get_mut(sandbox_id) {
            entry.state = SandboxState::Ready;
        }
    }

    pub async fn list(&self) -> Vec<SandboxEntry> {
        self.inner.read().await.values().cloned().collect()
    }

    pub async fn list_by_session(&self, session_id: &str) -> Vec<SandboxEntry> {
        self.inner
            .read()
            .await
            .values()
            .filter(|e| e.session_id == session_id)
            .cloned()
            .collect()
    }

    pub async fn count(&self) -> usize {
        self.inner.read().await.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_state_map_insert_get() {
        let map = StateMap::new();
        let entry = SandboxEntry::new(
            "sb-1".into(),
            "ctr-1".into(),
            "python3".into(),
            "sess-1".into(),
            "/tmp/setu-sandboxes/sb-1".into(),
        );
        map.insert(entry).await;
        let got = map.get("sb-1").await.unwrap();
        assert_eq!(got.container_id, "ctr-1");
        assert_eq!(got.template_id, "python3");
        assert_eq!(got.state, SandboxState::Starting);
    }

    #[tokio::test]
    async fn test_state_transitions() {
        let map = StateMap::new();
        let entry = SandboxEntry::new(
            "sb-2".into(),
            "ctr-2".into(),
            "multi".into(),
            "sess-2".into(),
            "/tmp/setu-sandboxes/sb-2".into(),
        );
        map.insert(entry).await;

        map.set_state("sb-2", SandboxState::Ready).await;
        assert_eq!(map.get("sb-2").await.unwrap().state, SandboxState::Ready);

        map.mark_exec_start("sb-2").await;
        let e = map.get("sb-2").await.unwrap();
        assert_eq!(e.state, SandboxState::Executing);
        assert_eq!(e.exec_count, 1);
        assert!(e.last_exec_at_ms > 0);

        map.mark_exec_done("sb-2").await;
        assert_eq!(map.get("sb-2").await.unwrap().state, SandboxState::Ready);
    }

    #[tokio::test]
    async fn test_remove_and_count() {
        let map = StateMap::new();
        map.insert(SandboxEntry::new(
            "sb-a".into(), "c-a".into(), "t".into(), "s".into(), "/tmp/a".into(),
        )).await;
        map.insert(SandboxEntry::new(
            "sb-b".into(), "c-b".into(), "t".into(), "s".into(), "/tmp/b".into(),
        )).await;

        assert_eq!(map.count().await, 2);
        map.remove("sb-a").await;
        assert_eq!(map.count().await, 1);
        assert!(map.get("sb-a").await.is_none());
    }

    #[tokio::test]
    async fn test_list_by_session() {
        let map = StateMap::new();
        map.insert(SandboxEntry::new(
            "sb-1".into(), "c-1".into(), "t".into(), "sess-A".into(), "/tmp/1".into(),
        )).await;
        map.insert(SandboxEntry::new(
            "sb-2".into(), "c-2".into(), "t".into(), "sess-B".into(), "/tmp/2".into(),
        )).await;
        map.insert(SandboxEntry::new(
            "sb-3".into(), "c-3".into(), "t".into(), "sess-A".into(), "/tmp/3".into(),
        )).await;

        let a = map.list_by_session("sess-A").await;
        assert_eq!(a.len(), 2);
        let b = map.list_by_session("sess-B").await;
        assert_eq!(b.len(), 1);
    }
}
