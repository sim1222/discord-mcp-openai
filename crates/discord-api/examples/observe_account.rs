//! Observe Gateway read-state availability without printing account data.

use std::sync::Arc;

use discord_api::{
    account_observation::AccountObserver,
    gateway_session::{Hold, HoldLedger, LedgerError},
    DiscordClient, Token,
};

/// The example keeps no record across runs: it prints a hold instead, so the
/// operator learns that the account must not be observed again unchecked.
struct PrintedHolds;

impl HoldLedger for PrintedHolds {
    fn record_hold(
        &self,
        hold: Hold,
        _at: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), LedgerError> {
        eprintln!(
            "gateway hold learned: {}; do not run again before it is resolved",
            hold.name()
        );
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let token_file = std::env::args().nth(1).ok_or("expected token file path")?;
    let token = Token::new(std::fs::read_to_string(token_file)?)?;
    let snapshot = DiscordClient::new(token)?
        .observe_account(Arc::new(PrintedHolds))
        .await?;
    println!(
        "{}",
        serde_json::json!({
            "read_state_entries":snapshot.read_states.len(),
            "channels_observed":snapshot.channels.len(),
            "partial":snapshot.partial,
            "discord_counts_observed":snapshot.read_states.iter().filter(|state|state.discord_mention_count.is_some()).count(),
            "inventory_complete":snapshot.inventory_complete
        })
    );
    Ok(())
}
