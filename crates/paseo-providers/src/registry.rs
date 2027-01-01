use crate::{
    antigravity::AntigravityCodec,
    claude::ClaudeCodec,
    codex::CodexCodec,
    contract::*,
    runtime::{SessionHandle, spawn_session},
};
use std::{collections::HashMap, sync::Arc};
type Factory = Arc<dyn Fn() -> Box<dyn Codec> + Send + Sync>;
#[derive(Clone)]
pub struct ProviderRegistry {
    factories: HashMap<ProviderKind, Factory>,
}
impl Default for ProviderRegistry {
    fn default() -> Self {
        Self::new()
    }
}
impl ProviderRegistry {
    pub fn new() -> Self {
        Self {
            factories: HashMap::new(),
        }
        .with_codec(ProviderKind::OpenCode, || {
            Box::new(crate::OpenCodeCodec::default())
        })
        .with_codec(ProviderKind::Claude, || Box::new(ClaudeCodec::new()))
        .with_codec(ProviderKind::Codex, || Box::new(CodexCodec::new()))
        .with_codec(ProviderKind::Antigravity, || {
            Box::new(AntigravityCodec::new())
        })
    }
    pub fn with_codec(
        mut self,
        kind: ProviderKind,
        factory: impl Fn() -> Box<dyn Codec> + Send + Sync + 'static,
    ) -> Self {
        self.factories.insert(kind, Arc::new(factory));
        self
    }
    pub fn contains(&self, kind: ProviderKind) -> bool {
        self.factories.contains_key(&kind)
    }
    pub async fn spawn(&self, spec: SessionSpec) -> Result<SessionHandle> {
        let factory = self
            .factories
            .get(&spec.provider)
            .ok_or_else(|| ProviderError::Unsupported(format!("{:?}", spec.provider)))?;
        spawn_session(spec, factory()).await
    }
}
