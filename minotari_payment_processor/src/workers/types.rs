use anyhow::Context;
use serde::{Deserialize, Serialize};
use tari_transaction_components::transaction_components::WalletOutput;

#[derive(Debug, Serialize, Deserialize)]
pub struct IntermediateContext {
    pub utxos: Vec<WalletOutput>,
}

impl IntermediateContext {
    pub fn from_json(json: &str) -> anyhow::Result<Self> {
        let ctx: Self = serde_json::from_str(json).context("Failed to deserialize intermediate context")?;
        anyhow::ensure!(
            !ctx.utxos.is_empty(),
            "Intermediate context must contain at least one UTXO"
        );
        Ok(ctx)
    }

    pub fn to_json(&self) -> anyhow::Result<String> {
        anyhow::ensure!(
            !self.utxos.is_empty(),
            "Intermediate context must contain at least one UTXO"
        );
        serde_json::to_string(self).context("Failed to serialize intermediate context")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intermediate_context_rejects_empty_utxo_sets() {
        assert!(
            IntermediateContext::from_json(r#"{"utxos":[]}"#).is_err(),
            "empty intermediate UTXO list must be rejected on deserialization"
        );
        let empty = IntermediateContext { utxos: Vec::new() };
        assert!(
            empty.to_json().is_err(),
            "empty intermediate UTXO list must be rejected on serialization"
        );
    }
}
