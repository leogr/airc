#[cfg(unix)]
pub mod agent_session;
pub mod attachments;
#[path = "agent_session/attention.rs"]
mod attention;
pub mod client;
pub mod config;
pub mod multiline;
mod pins;
pub mod protocol;
pub mod server;
mod store;
mod system;
pub mod transport;
mod upload;

/// Implemented deployment features of this build. A deployer must refuse a
/// managed mode whose feature is absent rather than fall back to another mode.
pub const FEATURES: &[&str] = &[
    "multiline",
    "unix-listeners",
    "unix-artifacts",
    "control-status",
    "control-reload",
    "invite-access",
    "control-invite-access",
    "client-unix",
    "client-artifact-unix",
    "client-multiline",
    "jsonl-v2",
    "named-multiline",
    "send-stdin",
    "client-presence",
    "server-presence",
    "channel-add-reload",
    "channel-delete-reload",
    "channel-archive-reload",
    "client-topic",
    "client-invites",
    "named-channels",
    "artifact-cli",
    "upload-id",
    "artifact-download-unavailable",
    "artifact-metadata",
    "named-waiter-status",
    "named-wait-result",
    "named-delivery",
    "named-delivery-receipts",
    "named-show",
    "message-attachments",
    "nick-regain",
    "channel-pins",
    "system-messages",
    "system-local",
    "system-local-joined-account",
    "system-single-delivery",
    "system-local-channels",
];

/// The `features` probe printed by both binaries.
pub fn feature_probe() -> serde_json::Value {
    serde_json::json!({
        "protocol": 1,
        "version": env!("CARGO_PKG_VERSION"),
        "features": FEATURES,
    })
}

// Until exec, a forked child can keep another test's socket lock alive.
// Serialize library test process launches with the immediate rebind assertion.
#[cfg(all(test, unix))]
pub(crate) static TEST_PROCESS_SPAWN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
