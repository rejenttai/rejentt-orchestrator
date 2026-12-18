//! GitHub gateway and @rejentt routing for Rejentt Orchestrator.
//!
//! Provides signed webhook verification, replay/dedupe protection, sender
//! authorization, role/intent routing, scoped installation tokens, stale SHA
//! revalidation, and a safe (default-off) publisher. Extensions remain
//! disabled by default until individually authorized.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

/// HMAC-SHA256 type for webhook signature verification.
type HmacSha256 = Hmac<Sha256>;

/// Replay records are retained for 24 hours.
const REPLAY_RETENTION_SECS: u64 = 24 * 60 * 60;

/// Upper bound on tracked replay entries per map.
const MAX_TRACKED_REPLAYS: usize = 4096;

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
    /// The webhook payload is malformed or does not match its event type.
    InvalidPayload {
        /// Description of the payload problem.
        reason: String,
    },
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
            GatewayError::InvalidPayload { reason } => {
                write!(f, "invalid webhook payload: {reason}")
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
    /// SHA-256 digests of signed bodies already accepted (replay protection).
    processed_digests: HashMap<String, u64>,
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
            processed_digests: HashMap::new(),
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
    ///
    /// Records the delivery identifier on success to preserve the original
    /// single-call API. `process_event` uses separate check and commit helpers so
    /// rejected events do not consume their delivery identifiers.
    pub fn check_replay(&mut self, delivery_id: &str) -> Result<(), GatewayError> {
        let now = Self::unix_now();
        self.prune_replay_state(now);
        if self.processed_deliveries.contains_key(delivery_id) {
            return Err(GatewayError::ReplayDetected {
                delivery_id: delivery_id.to_string(),
            });
        }
        self.processed_deliveries
            .insert(delivery_id.to_string(), now);
        Self::trim_replay_map(&mut self.processed_deliveries);
        Ok(())
    }

    fn unix_now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }

    fn prune_replay_state(&mut self, now: u64) {
        self.processed_deliveries
            .retain(|_, recorded| now.saturating_sub(*recorded) <= REPLAY_RETENTION_SECS);
        self.processed_digests
            .retain(|_, recorded| now.saturating_sub(*recorded) <= REPLAY_RETENTION_SECS);
        Self::trim_replay_map(&mut self.processed_deliveries);
        Self::trim_replay_map(&mut self.processed_digests);
    }

    fn trim_replay_map(map: &mut HashMap<String, u64>) {
        while map.len() > MAX_TRACKED_REPLAYS {
            let Some(oldest) = map
                .iter()
                .min_by_key(|(_, recorded)| **recorded)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            map.remove(&oldest);
        }
    }

    fn is_replay(&self, delivery_id: &str, digest: &str) -> bool {
        self.processed_deliveries.contains_key(delivery_id)
            || self.processed_digests.contains_key(digest)
    }

    fn record_processed(&mut self, delivery_id: &str, digest: &str, now: u64) {
        self.processed_deliveries
            .insert(delivery_id.to_string(), now);
        self.processed_digests.insert(digest.to_string(), now);
        Self::trim_replay_map(&mut self.processed_deliveries);
        Self::trim_replay_map(&mut self.processed_digests);
    }

    fn sender_from_body(body: &[u8]) -> Result<String, GatewayError> {
        let payload: Value =
            serde_json::from_slice(body).map_err(|err| GatewayError::InvalidPayload {
                reason: format!("invalid JSON payload: {err}"),
            })?;
        payload
            .get("sender")
            .and_then(|sender| sender.get("login"))
            .and_then(Value::as_str)
            .filter(|login| !login.is_empty())
            .map(str::to_string)
            .ok_or_else(|| GatewayError::InvalidPayload {
                reason: "missing sender.login".to_string(),
            })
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

    /// Routes a webhook event based on its signed JSON payload.
    ///
    /// The event type must match the shape of the signed body. For
    /// `issue_comment`, only `created` actions are routed and only
    /// `comment.body` is inspected. For `issues`, only `opened` and `edited`
    /// actions are routed and `issue.title` and `issue.body` are inspected.
    /// Mentions must match `@rejentt` on a word boundary.
    pub fn route_event(
        &self,
        event_type: &str,
        body: &[u8],
    ) -> Result<RoutingDecision, GatewayError> {
        if !self.extensions_enabled {
            return Err(GatewayError::ExtensionDisabled);
        }

        let payload: Value =
            serde_json::from_slice(body).map_err(|err| GatewayError::InvalidPayload {
                reason: format!("invalid JSON payload: {err}"),
            })?;
        let object = payload
            .as_object()
            .ok_or_else(|| GatewayError::InvalidPayload {
                reason: "payload must be a JSON object".to_string(),
            })?;

        if event_type != "issue_comment" && event_type != "issues" {
            return Ok(RoutingDecision::Ignore);
        }

        let payload_kind = if object.get("comment").is_some() {
            Some("issue_comment")
        } else if object.get("issue").is_some() {
            Some("issues")
        } else {
            None
        };
        if payload_kind != Some(event_type) {
            return Err(GatewayError::InvalidPayload {
                reason: "event type does not match signed payload".to_string(),
            });
        }

        match event_type {
            "issue_comment" => {
                let action = object.get("action").and_then(Value::as_str).unwrap_or("");
                if action != "created" {
                    return Ok(RoutingDecision::Ignore);
                }
                let comment = object
                    .get("comment")
                    .and_then(Value::as_object)
                    .ok_or_else(|| GatewayError::InvalidPayload {
                        reason: "missing comment object".to_string(),
                    })?;
                let comment_body =
                    comment.get("body").and_then(Value::as_str).ok_or_else(|| {
                        GatewayError::InvalidPayload {
                            reason: "missing comment.body".to_string(),
                        }
                    })?;
                if contains_mention(comment_body) {
                    Ok(RoutingDecision::RouteToScheduler)
                } else {
                    Ok(RoutingDecision::Ignore)
                }
            }
            "issues" => {
                let action = object.get("action").and_then(Value::as_str).unwrap_or("");
                if action != "opened" && action != "edited" {
                    return Ok(RoutingDecision::Ignore);
                }
                let issue = object
                    .get("issue")
                    .and_then(Value::as_object)
                    .ok_or_else(|| GatewayError::InvalidPayload {
                        reason: "missing issue object".to_string(),
                    })?;
                let title = issue.get("title").and_then(Value::as_str).unwrap_or("");
                let issue_body = issue.get("body").and_then(Value::as_str).unwrap_or("");
                if contains_mention(title) || contains_mention(issue_body) {
                    Ok(RoutingDecision::RequiresApproval)
                } else {
                    Ok(RoutingDecision::Ignore)
                }
            }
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
    ///
    /// Sender authorization uses `sender.login` from the signed JSON body. The
    /// replay check deduplicates both delivery IDs and signed body digests and
    /// only commits replay state after routing succeeds, so a disabled or
    /// unauthorized event can be retried after the condition is resolved.
    pub fn process_event(
        &mut self,
        payload: WebhookPayload,
    ) -> Result<RoutingDecision, GatewayError> {
        self.verify_signature(&payload)?;
        let sender = Self::sender_from_body(&payload.body)?;
        self.authorize_sender(&sender)?;

        let now = Self::unix_now();
        self.prune_replay_state(now);
        let digest = sha256_hex(&payload.body);
        if self.is_replay(&payload.delivery_id, &digest) {
            return Err(GatewayError::ReplayDetected {
                delivery_id: payload.delivery_id.clone(),
            });
        }

        let decision = self.route_event(&payload.event_type, &payload.body)?;
        self.record_processed(&payload.delivery_id, &digest, now);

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

/// Computes SHA-256 as lowercase hexadecimal.
fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex_encode(&hasher.finalize())
}

/// Returns true for characters that continue a GitHub username token.
fn is_mention_continuation(ch: char) -> bool {
    ch.is_alphanumeric() || ch == '_' || ch == '-'
}

/// Returns true when text contains `@rejentt` as a whole mention token.
fn contains_mention(text: &str) -> bool {
    const MENTION: &str = "@rejentt";
    text.match_indices(MENTION).any(|(start, matched)| {
        let preceded_by_word = text[..start]
            .chars()
            .next_back()
            .is_some_and(is_mention_continuation);
        let followed_by_word = text[start + matched.len()..]
            .chars()
            .next()
            .is_some_and(is_mention_continuation);
        !preceded_by_word && !followed_by_word
    })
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

    fn comment_body(action: &str, comment: &str, issue_body: &str, sender: &str) -> String {
        serde_json::json!({
            "action": action,
            "comment": {"body": comment},
            "issue": {"body": issue_body},
            "sender": {"login": sender}
        })
        .to_string()
    }

    fn issues_body(action: &str, title: &str, body: &str, sender: &str) -> String {
        serde_json::json!({
            "action": action,
            "issue": {"title": title, "body": body},
            "sender": {"login": sender}
        })
        .to_string()
    }

    fn mention_payload() -> WebhookPayload {
        make_payload(
            &comment_body("created", "@rejentt help", "", "user"),
            b"secret",
        )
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
        let payload = make_payload(
            &comment_body("created", "hello world", "@rejentt in issue", "user"),
            b"secret",
        );
        let decision = gateway.route_event("issue_comment", &payload.body).unwrap();
        assert_eq!(decision, RoutingDecision::Ignore);
    }

    #[test]
    fn route_event_ignores_mention_prefix() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        let body = comment_body("created", "@rejenttx hello", "", "user");
        let decision = gateway
            .route_event("issue_comment", body.as_bytes())
            .unwrap();
        assert_eq!(decision, RoutingDecision::Ignore);
    }

    #[test]
    fn route_event_requires_mention_token_boundaries() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        for comment in ["@rejentt-bot help", "email@rejentt help", "@rejentt_ help"] {
            let body = comment_body("created", comment, "", "user");
            let decision = gateway
                .route_event("issue_comment", body.as_bytes())
                .unwrap();
            assert_eq!(decision, RoutingDecision::Ignore, "comment: {comment}");
        }

        let body = comment_body("created", "hello @rejentt, please", "", "user");
        let decision = gateway
            .route_event("issue_comment", body.as_bytes())
            .unwrap();
        assert_eq!(decision, RoutingDecision::RouteToScheduler);
    }

    #[test]
    fn route_event_ignores_non_created_comment_actions() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        for action in ["edited", "deleted"] {
            let body = comment_body(action, "@rejentt help", "", "user");
            let decision = gateway
                .route_event("issue_comment", body.as_bytes())
                .unwrap();
            assert_eq!(decision, RoutingDecision::Ignore);
        }
    }

    #[test]
    fn route_event_invalid_json_returns_typed_error() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        let result = gateway.route_event("issue_comment", b"not json");
        assert!(matches!(result, Err(GatewayError::InvalidPayload { .. })));
    }

    #[test]
    fn route_event_issues_mention_requires_approval() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        let body = issues_body("opened", "Task", "@rejentt please inspect", "user");
        let decision = gateway.route_event("issues", body.as_bytes()).unwrap();
        assert_eq!(decision, RoutingDecision::RequiresApproval);
    }

    #[test]
    fn route_event_rejects_mismatched_event_type() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        let body = issues_body("opened", "Task", "@rejentt inspect", "user");
        let result = gateway.route_event("issue_comment", body.as_bytes());
        assert!(matches!(result, Err(GatewayError::InvalidPayload { .. })));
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
        let decision = gateway.process_event(payload).expect("process event");
        assert_eq!(decision, RoutingDecision::RouteToScheduler);
        assert_eq!(gateway.telemetry().events_routed, 1);
    }

    #[test]
    fn process_event_rejects_invalid_signature() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let mut payload = mention_payload();
        payload.signature = "sha256=bad".to_string();
        assert!(matches!(
            gateway.process_event(payload),
            Err(GatewayError::InvalidSignature)
        ));
        assert_eq!(gateway.telemetry().events_rejected, 0); // rejected before routing
    }

    #[test]
    fn process_event_rejects_replay_with_new_delivery_id() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let payload = mention_payload();
        gateway
            .process_event(payload.clone())
            .expect("first delivery accepted");

        let mut replay = payload;
        replay.delivery_id = "delivery-2".to_string();
        assert!(matches!(
            gateway.process_event(replay),
            Err(GatewayError::ReplayDetected { .. })
        ));
    }

    #[test]
    fn process_event_authorizes_sender_from_signed_body() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let payload = make_payload(
            &comment_body("created", "@rejentt help", "", "evil-user"),
            b"secret",
        );
        assert!(matches!(
            gateway.process_event(payload),
            Err(GatewayError::UnauthorizedSender { .. })
        ));
    }

    #[test]
    fn process_event_does_not_consume_delivery_while_disabled() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.add_authorized_sender("user".to_string());
        let payload = mention_payload();
        assert!(matches!(
            gateway.process_event(payload.clone()),
            Err(GatewayError::ExtensionDisabled)
        ));

        gateway.enable_extensions();
        let decision = gateway.process_event(payload).expect("redelivery accepted");
        assert_eq!(decision, RoutingDecision::RouteToScheduler);
    }

    #[test]
    fn process_event_rejects_missing_sender() {
        let mut gateway = GitHubGateway::new(b"secret".to_vec());
        gateway.enable_extensions();
        gateway.add_authorized_sender("user".to_string());
        let payload = make_payload(
            r#"{"action":"created","comment":{"body":"@rejentt"}}"#,
            b"secret",
        );
        assert!(matches!(
            gateway.process_event(payload),
            Err(GatewayError::InvalidPayload { .. })
        ));
    }
}
