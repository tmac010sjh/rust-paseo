use crate::contract::*;
use tokio::sync::mpsc;
#[derive(Debug, Clone)]
pub struct ExitReport { pub code: Option<i32>, pub pending_count: usize, pub stderr_bytes: u64, pub error: Option<String> }
pub struct SessionHandle { pub events: mpsc::Receiver<ProviderEvent> }
impl SessionHandle {
    pub async fn send(&self, _: Command) -> Result<()> { Err(ProviderError::Unsupported("runtime not integrated yet".into())) }
    pub fn interrupt(&self) -> Result<()> { Err(ProviderError::Unsupported("runtime not integrated yet".into())) }
    pub async fn close(&mut self) -> Result<ExitReport> { Err(ProviderError::Unsupported("runtime not integrated yet".into())) }
}
pub async fn spawn_session(_: SessionSpec, _: Box<dyn Codec>) -> Result<SessionHandle> { Err(ProviderError::Unsupported("runtime not integrated yet".into())) }
