use std::{collections::HashMap, sync::Arc};
use crate::{contract::*, runtime::{SessionHandle, spawn_session}};
type Factory = Arc<dyn Fn() -> Box<dyn Codec> + Send + Sync>;
#[derive(Clone)]
pub struct ProviderRegistry { factories: HashMap<ProviderKind, Factory> }
impl Default for ProviderRegistry { fn default() -> Self { Self::new() } }
impl ProviderRegistry {
    pub fn new() -> Self {
        Self { factories: HashMap::new() }
            .with_codec(ProviderKind::Claude, || Box::new(UnavailableCodec))
            .with_codec(ProviderKind::Codex, || Box::new(UnavailableCodec))
    }
    pub fn with_codec(mut self, kind: ProviderKind, factory: impl Fn() -> Box<dyn Codec> + Send + Sync + 'static) -> Self {
        self.factories.insert(kind, Arc::new(factory)); self
    }
    pub fn contains(&self, kind: ProviderKind) -> bool { self.factories.contains_key(&kind) }
    pub async fn spawn(&self, spec: SessionSpec) -> Result<SessionHandle> {
        let factory = self.factories.get(&spec.provider).ok_or_else(|| ProviderError::Unsupported(format!("{:?}", spec.provider)))?;
        spawn_session(spec, factory()).await
    }
}
struct UnavailableCodec;
impl Codec for UnavailableCodec {
    fn start(&mut self, _: &SessionSpec) -> Result<Vec<Action>> { Err(ProviderError::Unsupported("codec not integrated yet".into())) }
    fn on_command(&mut self, _: Command) -> Result<Vec<Action>> { Err(ProviderError::Unsupported("codec not integrated yet".into())) }
    fn on_frame(&mut self, _: serde_json::Value) -> Result<Vec<Action>> { Err(ProviderError::Unsupported("codec not integrated yet".into())) }
    fn on_exit(&mut self, _: Option<i32>) -> Result<Vec<Action>> { Err(ProviderError::Unsupported("codec not integrated yet".into())) }
}
