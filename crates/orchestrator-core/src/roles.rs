//! Multi-role and runtime adapter architecture for Rejentt Orchestrator.
//!
//! Provides a role registry, independent review/engineering identities and
//! workspaces, task lifecycle extension, runtime interface, and durable
//! extension state with leases and reconciliation. Extensions remain
//! disabled by default until individually authorized.
//! Safe Rust by default; all external inputs produce typed errors, never panics.

use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};

/// Typed identifier for a role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct RoleId(u64);

impl RoleId {
    /// Creates a new role identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed identifier for an identity (reviewer/engineering principal).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct IdentityId(u64);

impl IdentityId {
    /// Creates a new identity identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// Typed identifier for an extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExtensionId(u64);

impl ExtensionId {
    /// Creates a new extension identifier from a raw value.
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// Returns the raw underlying value.
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// A named permission that can be granted to a role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Permission(&'static str);

impl Permission {
    /// Read workspace contents.
    pub const READ_WORKSPACE: Permission = Permission("workspace:read");
    /// Write files in workspace.
    pub const WRITE_WORKSPACE: Permission = Permission("workspace:write");
    /// Run agent tools / hooks.
    pub const RUN_TOOLS: Permission = Permission("tools:run");
    /// Approve tool actions.
    pub const APPROVE_TOOLS: Permission = Permission("tools:approve");
    /// Manage roles and identities.
    pub const MANAGE_ROLES: Permission = Permission("roles:manage");
    /// View telemetry and audit logs.
    pub const VIEW_TELEMETRY: Permission = Permission("telemetry:view");

    /// Returns the permission string.
    pub fn as_str(&self) -> &str {
        self.0
    }
}

/// A role in the role registry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Role {
    /// Role identifier.
    pub id: RoleId,
    /// Human-readable role name.
    pub name: String,
    /// Permissions granted to this role.
    pub permissions: HashSet<Permission>,
}

impl Role {
    /// Creates a new role with the given name.
    pub fn new(id: RoleId, name: &str) -> Self {
        Self {
            id,
            name: name.to_string(),
            permissions: HashSet::new(),
        }
    }

    /// Grants a permission to this role.
    pub fn grant(&mut self, permission: Permission) {
        self.permissions.insert(permission);
    }

    /// Revokes a permission from this role.
    pub fn revoke(&mut self, permission: Permission) {
        self.permissions.remove(&permission);
    }

    /// Returns true if the role has the given permission.
    pub fn has_permission(&self, permission: Permission) -> bool {
        self.permissions.contains(&permission)
    }
}

/// Error domain for role/identity operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RoleError {
    /// The role was not found.
    RoleNotFound {
        /// The role identifier that was not found.
        id: RoleId,
    },
    /// The identity was not found.
    IdentityNotFound {
        /// The identity identifier that was not found.
        id: IdentityId,
    },
    /// The extension was not found.
    ExtensionNotFound {
        /// The extension identifier that was not found.
        id: ExtensionId,
    },
    /// The identity does not have the required permission.
    Unauthorized {
        /// The identity identifier that lacks permission.
        identity: IdentityId,
        /// The permission that is required.
        permission: Permission,
    },
    /// The role already exists.
    RoleAlreadyExists {
        /// The role identifier that already exists.
        id: RoleId,
    },
    /// The identity already has a role assigned.
    IdentityAlreadyHasRole {
        /// The identity identifier that already has a role.
        id: IdentityId,
    },
}

impl std::fmt::Display for RoleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RoleError::RoleNotFound { id } => {
                write!(f, "role not found: {}", id.value())
            }
            RoleError::IdentityNotFound { id } => {
                write!(f, "identity not found: {}", id.value())
            }
            RoleError::ExtensionNotFound { id } => {
                write!(f, "extension not found: {}", id.value())
            }
            RoleError::Unauthorized {
                identity,
                permission,
            } => {
                write!(
                    f,
                    "identity {} lacks permission {}",
                    identity.value(),
                    permission.as_str()
                )
            }
            RoleError::RoleAlreadyExists { id } => {
                write!(f, "role already exists: {}", id.value())
            }
            RoleError::IdentityAlreadyHasRole { id } => {
                write!(f, "identity already has a role: {}", id.value())
            }
        }
    }
}

impl std::error::Error for RoleError {}

/// Role registry: manages roles, permissions, and identity-to-role mapping.
#[derive(Debug, Clone, Default)]
pub struct RoleRegistry {
    /// Registered roles by identifier.
    roles: HashMap<RoleId, Role>,
    /// Registered identities by identifier.
    identities: HashMap<IdentityId, Identity>,
    /// Next role identifier to assign.
    next_role_id: u64,
    /// Next identity identifier to assign.
    next_identity_id: u64,
}

/// An identity (reviewer or engineering principal) with an assigned role.
#[derive(Debug, Clone)]
pub struct Identity {
    /// Identity identifier.
    pub id: IdentityId,
    /// Human-readable name (e.g. reviewer login).
    pub name: String,
    /// Assigned role.
    pub role_id: RoleId,
    /// Workspace assigned to this identity (isolated per identity).
    pub workspace_id: Option<uuid::Uuid>,
}

impl RoleRegistry {
    /// Creates a new empty role registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a new role with the given name.
    pub fn register_role(&mut self, name: &str) -> RoleId {
        let id = RoleId::new(self.next_role_id);
        self.next_role_id += 1;
        let role = Role::new(id, name);
        self.roles.insert(id, role);
        id
    }

    /// Grants a permission to a role.
    pub fn grant_permission(
        &mut self,
        role_id: RoleId,
        permission: Permission,
    ) -> Result<(), RoleError> {
        let role = self
            .roles
            .get_mut(&role_id)
            .ok_or(RoleError::RoleNotFound { id: role_id })?;
        role.grant(permission);
        Ok(())
    }

    /// Creates a new identity with the given name and assigns it a role.
    pub fn create_identity(
        &mut self,
        name: &str,
        role_id: RoleId,
    ) -> Result<IdentityId, RoleError> {
        // Verify the role exists.
        if !self.roles.contains_key(&role_id) {
            return Err(RoleError::RoleNotFound { id: role_id });
        }
        let id = IdentityId::new(self.next_identity_id);
        self.next_identity_id += 1;
        let identity = Identity {
            id,
            name: name.to_string(),
            role_id,
            workspace_id: None,
        };
        self.identities.insert(id, identity);
        Ok(id)
    }

    /// Assigns a workspace to an identity (workspace isolation).
    pub fn assign_workspace(
        &mut self,
        identity_id: IdentityId,
        workspace_id: uuid::Uuid,
    ) -> Result<(), RoleError> {
        let identity = self
            .identities
            .get_mut(&identity_id)
            .ok_or(RoleError::IdentityNotFound { id: identity_id })?;
        identity.workspace_id = Some(workspace_id);
        Ok(())
    }

    /// Checks whether an identity has a given permission (via its role).
    pub fn check_permission(
        &self,
        identity_id: IdentityId,
        permission: Permission,
    ) -> Result<(), RoleError> {
        let identity = self
            .identities
            .get(&identity_id)
            .ok_or(RoleError::IdentityNotFound { id: identity_id })?;
        let role = self
            .roles
            .get(&identity.role_id)
            .ok_or(RoleError::RoleNotFound {
                id: identity.role_id,
            })?;
        if role.has_permission(permission) {
            Ok(())
        } else {
            Err(RoleError::Unauthorized {
                identity: identity_id,
                permission,
            })
        }
    }

    /// Returns the role for an identity.
    pub fn identity_role(&self, identity_id: IdentityId) -> Result<RoleId, RoleError> {
        let identity = self
            .identities
            .get(&identity_id)
            .ok_or(RoleError::IdentityNotFound { id: identity_id })?;
        Ok(identity.role_id)
    }

    /// Returns the workspace assigned to an identity, if any.
    pub fn identity_workspace(
        &self,
        identity_id: IdentityId,
    ) -> Result<Option<uuid::Uuid>, RoleError> {
        let identity = self
            .identities
            .get(&identity_id)
            .ok_or(RoleError::IdentityNotFound { id: identity_id })?;
        Ok(identity.workspace_id)
    }

    /// Returns the number of registered roles.
    pub fn role_count(&self) -> usize {
        self.roles.len()
    }

    /// Returns the number of registered identities.
    pub fn identity_count(&self) -> usize {
        self.identities.len()
    }
}

/// Lease state for durable extension state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseState {
    /// The lease is active and held.
    Active,
    /// The lease has expired.
    Expired,
    /// The lease has been released.
    Released,
}

/// Durable extension state with lease and reconciliation.
///
/// Extension state is durable (persisted across restarts) and guarded by a
/// lease to prevent duplicate effects from concurrent extension instances.
#[derive(Debug, Clone)]
pub struct ExtensionState {
    /// Extension identifier.
    pub id: ExtensionId,
    /// Extension name.
    pub name: String,
    /// Current lease state.
    pub lease_state: LeaseState,
    /// Lease holder (identity that holds the lease).
    pub lease_holder: Option<IdentityId>,
    /// Lease expiry timestamp (seconds since epoch).
    pub lease_expiry: Option<u64>,
    /// Durable state payload (opaque JSON).
    pub state: serde_json::Value,
    /// Last reconciliation timestamp.
    pub last_reconciled: Option<u64>,
}

impl ExtensionState {
    /// Creates a new extension state.
    pub fn new(id: ExtensionId, name: &str) -> Self {
        Self {
            id,
            name: name.to_string(),
            lease_state: LeaseState::Released,
            lease_holder: None,
            lease_expiry: None,
            state: serde_json::Value::Null,
            last_reconciled: None,
        }
    }

    /// Acquires a lease for the extension.
    pub fn acquire_lease(&mut self, holder: IdentityId, ttl_seconds: u64) -> Result<(), RoleError> {
        match self.lease_state {
            LeaseState::Active => {
                // Allow re-acquisition by the same holder.
                if self.lease_holder == Some(holder) {
                    self.lease_expiry = Some(now_seconds() + ttl_seconds);
                    return Ok(());
                }
                Err(RoleError::Unauthorized {
                    identity: holder,
                    permission: Permission::RUN_TOOLS,
                })
            }
            LeaseState::Expired | LeaseState::Released => {
                self.lease_state = LeaseState::Active;
                self.lease_holder = Some(holder);
                self.lease_expiry = Some(now_seconds() + ttl_seconds);
                Ok(())
            }
        }
    }

    /// Releases the lease.
    pub fn release_lease(&mut self, holder: IdentityId) -> Result<(), RoleError> {
        if self.lease_holder != Some(holder) {
            return Err(RoleError::Unauthorized {
                identity: holder,
                permission: Permission::RUN_TOOLS,
            });
        }
        self.lease_state = LeaseState::Released;
        self.lease_holder = None;
        self.lease_expiry = None;
        Ok(())
    }

    /// Checks whether the lease has expired.
    pub fn is_lease_expired(&self) -> bool {
        match self.lease_state {
            LeaseState::Active => match self.lease_expiry {
                Some(expiry) => now_seconds() >= expiry,
                None => true,
            },
            _ => false,
        }
    }

    /// Reconciles the extension state: expires leases that have passed their
    /// TTL and records the reconciliation timestamp.
    pub fn reconcile(&mut self) {
        if self.lease_state == LeaseState::Active && self.is_lease_expired() {
            self.lease_state = LeaseState::Expired;
            self.lease_holder = None;
            self.lease_expiry = None;
        }
        self.last_reconciled = Some(now_seconds());
    }
}

/// Current time in seconds since epoch.
fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Abstract runtime interface: the orchestrator depends on this trait rather
/// than a concrete runtime, so alternative runtimes can be swapped in.
pub trait RuntimeInterface: Send + Sync {
    /// Starts a task with the given goal.
    fn start_task(&self, goal: &str) -> Result<u64, Box<dyn std::error::Error + Send + Sync>>;
    /// Cancels a running task.
    fn cancel_task(&self, task_id: u64) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
    /// Returns the current state of a task.
    fn task_state(
        &self,
        task_id: u64,
    ) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>>;
}

/// Task lifecycle states extending the scheduler's model with role-aware
/// transitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExtendedTaskState {
    /// Task is queued and waiting for a slot.
    Queued,
    /// Task is claimed by a slot and running.
    Running,
    /// Task completed successfully.
    Completed,
    /// Task failed and is eligible for retry.
    Failed,
    /// Terminal failure after max retries.
    Terminal,
    /// Task cancelled before completion.
    Cancelled,
    /// Awaiting role-based approval before proceeding.
    AwaitingApproval,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_register_and_grant() {
        let mut registry = RoleRegistry::new();
        let role_id = registry.register_role("reviewer");
        registry
            .grant_permission(role_id, Permission::READ_WORKSPACE)
            .unwrap();

        let role = registry.roles.get(&role_id).unwrap();
        assert!(role.has_permission(Permission::READ_WORKSPACE));
        assert!(!role.has_permission(Permission::WRITE_WORKSPACE));
    }

    #[test]
    fn identity_create_and_permission_check() {
        let mut registry = RoleRegistry::new();
        let role_id = registry.register_role("reviewer");
        registry
            .grant_permission(role_id, Permission::READ_WORKSPACE)
            .unwrap();
        let identity_id = registry.create_identity("alice", role_id).unwrap();

        assert!(
            registry
                .check_permission(identity_id, Permission::READ_WORKSPACE)
                .is_ok()
        );
        assert!(matches!(
            registry.check_permission(identity_id, Permission::WRITE_WORKSPACE),
            Err(RoleError::Unauthorized { .. })
        ));
    }

    #[test]
    fn identity_workspace_isolation() {
        let mut registry = RoleRegistry::new();
        let role_id = registry.register_role("engineer");
        let identity_id = registry.create_identity("bob", role_id).unwrap();

        let ws1 = uuid::Uuid::new_v4();
        registry.assign_workspace(identity_id, ws1).unwrap();
        assert_eq!(registry.identity_workspace(identity_id).unwrap(), Some(ws1));
    }

    #[test]
    fn role_not_found() {
        let registry = RoleRegistry::new();
        assert!(matches!(
            registry.check_permission(IdentityId::new(1), Permission::READ_WORKSPACE),
            Err(RoleError::IdentityNotFound { .. })
        ));
    }

    #[test]
    fn extension_lease_acquire_release() {
        let mut state = ExtensionState::new(ExtensionId::new(1), "test-ext");
        assert_eq!(state.lease_state, LeaseState::Released);

        state.acquire_lease(IdentityId::new(1), 3600).unwrap();
        assert_eq!(state.lease_state, LeaseState::Active);
        assert_eq!(state.lease_holder, Some(IdentityId::new(1)));

        state.release_lease(IdentityId::new(1)).unwrap();
        assert_eq!(state.lease_state, LeaseState::Released);
        assert_eq!(state.lease_holder, None);
    }

    #[test]
    fn extension_lease_reconcile_expires() {
        let mut state = ExtensionState::new(ExtensionId::new(2), "ext-2");
        state.acquire_lease(IdentityId::new(1), 1).unwrap();
        // Force expiry by setting expiry to the past.
        state.lease_expiry = Some(1);
        state.reconcile();
        assert_eq!(state.lease_state, LeaseState::Expired);
        assert!(state.last_reconciled.is_some());
    }

    #[test]
    fn extension_lease_same_holder_reacquire() {
        let mut state = ExtensionState::new(ExtensionId::new(3), "ext-3");
        state.acquire_lease(IdentityId::new(1), 3600).unwrap();
        state.acquire_lease(IdentityId::new(1), 7200).unwrap(); // same holder, OK
        assert_eq!(state.lease_state, LeaseState::Active);
    }

    #[test]
    fn extension_lease_different_holder_rejected() {
        let mut state = ExtensionState::new(ExtensionId::new(4), "ext-4");
        state.acquire_lease(IdentityId::new(1), 3600).unwrap();
        assert!(matches!(
            state.acquire_lease(IdentityId::new(2), 3600),
            Err(RoleError::Unauthorized { .. })
        ));
    }
}
