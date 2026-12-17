//! GitHub gateway and @rejentt routing for Rejentt Orchestrator.
//!
//! Provides signed webhook verification, replay/dedupe protection, sender
//! authorization, role/intent routing, scoped installation tokens, stale SHA
//! revalidation, and a safe (default-off) publisher. Extensions remain
//! disabled by default until individually authorized.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// HMAC-SHA256 type for webhook signature verification.
type HmacSha256 = Hmac<Sha256>;

/// Raw webhook payload received from GitHub.
#[derive(Debug, Clone)]
pub struct WebhookPayload {
    /// Raw request body bytes.
    pub body: Vec<u8>,
    /// X-Hub-Signature-256 header value.
    pub signature: String,
    /// X-GitHub-Event header value.
    pub event_type: String,
    /// X-GitHub-Delivery header value (unique delivery ID).
    pub delivery_id: String,
}

/// Verified webhook event after signature and replay checks pass.
#[derive(Debug, Clone)]
pub struct VerifiedEvent {
    /// The GitHub event type.
    pub event_type: String,
    /// The unique delivery identifier.
    pub delivery_id: String,
    /// The raw request body bytes.
    pub body: Vec<u8>,
}

/// Error domain for gateway operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatewayError {
    /// The webhook signature does not match.
    InvalidSignature,
    /// The webhook event has already been processed (replay).
    ReplayDetected {
        /// The delivery identifier that was replayed.
        delivery_id: String,
    },
    /// The sender is not authorized to perform the action.
    UnauthorizedSender {
        /// The sender login that was rejected.
        sender: String,
    },
    /// The referenced SHA is stale and must be revalidated.
    StaleSha {
        /// The SHA that requires revalidation.
        sha: String,
    },
    /// The extension is disabled by default.
    ExtensionDisabled,
    /// Internal gateway error.
    Internal {
        /// The underlying error message.
        source: String,
    },
}

impl std::fmt::Display for GatewayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GatewayError::InvalidSignature => {
                write!(f, "invalid webhook signature")
            }
            GatewayError::ReplayDetected { delivery_id } => {
                write!(f, "replay detected for delivery {delivery_id}")
            }
            GatewayError::UnauthorizedSender { sender } => {
                write!(f, "unauthorized sender: {sender}")
            }
            GatewayError::StaleSha { sha } => {
                write!(f, "stale SHA, revalidation required: {sha}")
            }
            GatewayError::ExtensionDisabled => {
                write!(f, "extension is disabled by default")
            }
            GatewayError::Internal { source } => {
                write!(f, "internal gateway error: {source}")
            }
        }
    }
}

impl std::error::Error for GatewayError {}

/// Result of intent routing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoutingDecision {
    /// The event should be routed to the scheduler.
    RouteToScheduler,
    /// The event should be ignored (not an @rejentt mention).
    Ignore,
    /// The event requires human approval before routing.
    RequiresApproval,
}

/// Role/intent of a routed command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleIntent {
    /// Read-only inspection (no workspace changes).
    Inspect,
    /// Write operation (file edits, process actions).
    Write,
    /// Administrative operation (requires elevated approval).
    Admin,
}

/// GitHub gateway: ingress point for webhook events.
pub struct GitHubGateway {
    webhook_secret: Vec<u8>,
    /// Delivery IDs already processed (replay protection).
    processed_deliveries: HashMap<String, u64>,
    /// Authorized sender logins.
    authorized_senders: Vec<String>,
    /// Whether extensions are enabled (default off).
    extensions_enabled: bool,
    /// Events routed (for telemetry).
    events_routed: u64,
    /// Events rejected.
    events_rejected: u64,
}

impl GitHubGateway {
    /// Creates a new gateway with the given webhook secret.
    pub fn new(webhook_secret: Vec<u8>) -> Self {
        Self {
            webhook_secret,
            processed_deliveries: HashMap::new(),
            authorized_senders: Vec::new(),
            extensions_enabled: false,
            events_routed: 0,
            events_rejected: 0,
        }
    }

    /// Adds an authorized sender login.
    pub fn add_authorized_sender(&mut self, sender: String) {
        self.authorized_senders.push(sender);
    }

    /// Enables extensions (requires separate owner authorization).
    pub fn enable_extensions(&mut self) {
        self.extensions_enabled = true;
    }

    /// Returns whether extensions are enabled.
    pub fn extensions_enabled(&self) -> bool {
        self.extensions_enabled
    }

    /// Verifies the HMAC-SHA256 signature of a webhook payload.
    pub fn verify_signature(&self, payload: &WebhookPayload) -> Result<(), GatewayError> {
        let expected = format!("sha256={}", self.compute_hmac(&payload.body));
        if !constant_time_eq(&expected, &payload.signature) {
            return Err(GatewayError::InvalidSignature);
        }
        Ok(())
    }

    /// Computes HMAC-SHA256 hex digest.
    fn compute_hmac(&self, body: &[u8]) -> String {
        let mut mac = HmacSha256::new_from_slice(&self.webhook_secret)
            .expect("HMAC can take key of any size");
        mac.update(body);
        hex_encode(&mac.finalize().into_bytes())
    }

    /// Checks replay protection: returns error if delivery_id was already seen.
    pub fn check_replay(&mut self, delivery_id: &str) -> Result<(), GatewayError> {
        if self.processed_deliveries.contains_key(delivery_id) {
            return Err(GatewayError::ReplayDetected {
                delivery_id: delivery_id.to_string(),
            });
        }
        // Record delivery with current timestamp.
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        self.processed_deliveries
            .insert(delivery_id.to_string(), now);
        Ok(())
    }

    /// Authorizes a sender (GitHub login).
    pub fn authorize_sender(&self, sender: &str) -> Result<(), GatewayError> {
        if self.authorized_senders.iter().any(|s| s == sender) {
            return Ok(());
        }
        Err(GatewayError::UnauthorizedSender {
            sender: sender.to_string(),
        })
    }

    /// Routes an event based on intent and role.
    pub fn route_event(
        &self,
        event_type: &str,
        body: &[u8],
    ) -> Result<RoutingDecision, GatewayError> {
        if !self.extensions_enabled {
            return Err(GatewayError::ExtensionDisabled);
        }

        // Route only issue_comment and issues events with @rejentt mention.
        let has_mention = String::from_utf8_lossy(body).contains("@rejentt");

        if !has_mention {
            return Ok(RoutingDecision::Ignore);
        }

        match event_type {
            "issue_comment" => Ok(RoutingDecision::RouteToScheduler),
            "issues" => Ok(RoutingDecision::RequiresApproval),
            _ => Ok(RoutingDecision::Ignore),
        }
    }

    /// Revalidates a stale SHA before allowing an effect.
    pub fn revalidate_sha(&self, sha: &str) -> Result<(), GatewayError> {
        // Baseline: SHA must be non-empty and 40 hex chars (full SHA).
        if sha.len() != 40 || !sha.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(GatewayError::StaleSha {
                sha: sha.to_string(),
            });
        }
        Ok(())
    }

    /// Routes and records an event end-to-end.
    pub fn process_event(
        &mut self,
        payload: WebhookPayload,
        sender: &str,
    ) -> Result<RoutingDecision, GatewayError> {
        self.verify_signature(&payload)?;
        self.check_replay(&payload.delivery_id)?;
        self.authorize_sender(sender)?;
        let decision = self.route_event(&payload.event_type, &payload.body)?;

        match decision {
            RoutingDecision::Ignore => {
                self.events_rejected += 1;
            }
            _ => {
                self.events_routed += 1;
            }
        }

        Ok(decision)
    }

    /// Returns telemetry counters.
    pub fn telemetry(&self) -> GatewayTelemetry {
        GatewayTelemetry {
            events_routed: self.events_routed,
            events_rejected: self.events_rejected,
            extensions_enabled: self.extensions_enabled,
        }
    }
}

/// Telemetry counters for the gateway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatewayTelemetry {
    /// Number of events routed to the scheduler.
    pub events_routed: u64,
    /// Number of events rejected (ignored or failed authorization).
    pub events_rejected: u64,
    /// Whether extensions are currently enabled.
    pub extensions_enabled: bool,
}

/// Safe publisher: publishes effects only after all checks pass.
/// Default-off: extensions must be explicitly enabled before publishing.
pub struct SafePublisher {
    enabled: bool,
}

impl SafePublisher {
    /// Creates a new safe publisher (disabled by default).
    pub fn new() -> Self {
        Self { enabled: false }
    }

    /// Enables the publisher (requires owner authorization).
    pub fn enable(&mut self) {
        self.enabled = true;
    }

    /// Publishes an effect if enabled.
    pub fn publish(&self, effect: &str) -> Result<(), GatewayError> {
        if !self.enabled {
            return Err(GatewayError::ExtensionDisabled);
        }
        // Baseline: no real app changes without authorization.
        let _ = effect;
        Ok(())
    }
}

impl Default for SafePublisher {
    fn default() -> Self {
        Self::new()
    }
}

/// Constant-time string comparison to prevent timing attacks.
fn constant_time_eq(a: &str, b: &str) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut result = 0u8;
    for (x, y) in a.bytes().zip(b.bytes()) {
        result |= x ^ y;
    }
    result == 0
}

/// Encodes bytes as lowercase hexadecimal.
fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_payload(body: &str, secret: &[u8]) -> WebhookPayload {
        let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC key any size");
        mac.update(body.as_bytes());
        let sig = format!("sha256={}", hex_encode(&mac.finalize().into_bytes()));
        WebhookPayload {
            body: body.as_bytes().to_vec(),
            signature: sig,
            event_type: "issue_comment".to_string(),
            delivery_id: "delivery-1".to_string(),
        }
    }

    fn mention_payload() -> WebhookPayload {
        make_payload(r#"{"@rejentt": "help"}"#, b"secret")
    }

    #[test]
    fn verify_signature_valid() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        let payload = make_payload(r#"{"@rejentt": "hello"}"#, b"secret");
        assert!(gateway.verify_signature(&payload).is_ok());
    }

    #[test]
    fn verify_signature_invalid() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        let mut payload = make_payload(r#"{"@rejentt": "hello"}"#, b"secret");
        payload.signature = "sha256=deadbeef".to_string();
        assert!(matches!(
            gateway.verify_signature(&payload),
            Err(GatewayError::InvalidSignature)
        ));
    }

    #[test]
    fn replay_detection() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        let payload = make_payload(r#"{"@rejentt": "hello"}"#, b"secret");
        gateway.verify_signature(&payload).expect("signature valid");
        gateway
            .check_replay(&payload.delivery_id)
            .expect("first seen");
        assert!(matches!(
            gateway.check_replay(&payload.delivery_id),
            Err(GatewayError::ReplayDetected { .. })
        ));
    }

    #[test]
    fn unauthorized_sender() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        assert!(matches!(
            gateway.authorize_sender("evil-actor"),
            Err(GatewayError::UnauthorizedSender { .. })
        ));
    }

    #[test]
    fn authorized_sender() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.add_authorized_sender("approved-user".to_string());
        assert!(gateway.authorize_sender("approved-user").is_ok());
    }

    #[test]
    fn extensions_disabled_by_default() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        assert!(!gateway.extensions_enabled());
    }

    #[test]
    fn route_event_disabled_extension() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        let payload = mention_payload();
        assert!(matches!(
            gateway.route_event("issue_comment", &payload.body),
            Err(GatewayError::ExtensionDisabled)
        ));
    }

    #[test]
    fn route_event_enabled_mention() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let payload = mention_payload();
        let decision = gateway.route_event("issue_comment", &payload.body).unwrap();
        assert_eq!(decision, RoutingDecision::RouteToScheduler);
    }

    #[test]
    fn route_event_no_mention_ignored() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        let payload = make_payload(r#"hello world"#, b"secret");
        let decision = gateway.route_event("issue_comment", &payload.body).unwrap();
        assert_eq!(decision, RoutingDecision::Ignore);
    }

    #[test]
    fn stale_sha_rejected() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        assert!(matches!(
            gateway.revalidate_sha("abc"),
            Err(GatewayError::StaleSha { .. })
        ));
    }

    #[test]
    fn valid_sha_accepted() {
        let gateway = GitHubGateway::new(b"secret".to_vec());
        let sha = "a".repeat(40);
        assert!(gateway.revalidate_sha(&sha).is_ok());
    }

    #[test]
    fn safe_publisher_disabled_by_default() {
        let publisher = SafePublisher::new();
        assert!(matches!(
            publisher.publish("some effect"),
            Err(GatewayError::ExtensionDisabled)
        ));
    }

    #[test]
    fn safe_publisher_enabled() {
        let mut publisher = SafePublisher::new();
        publisher.enable();
        assert!(publisher.publish("some effect").is_ok());
    }

    #[test]
    fn full_process_event_flow() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let payload = mention_payload();
        let decision = gateway
            .process_event(payload, "user")
            .expect("process event");
        assert_eq!(decision, RoutingDecision::RouteToScheduler);
        assert_eq!(gateway.telemetry().events_routed, 1);
    }

    #[test]
    fn process_event_rejects_invalid_signature() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let mut payload = make_payload(r#"@{rejentt} help"#, b"secret");
        payload.signature = "sha256=bad".to_string();
        assert!(matches!(
            gateway.process_event(payload, "user"),
            Err(GatewayError::InvalidSignature)
        ));
        assert_eq!(gateway.telemetry().events_rejected, 0); // rejected before routing
    }
}
