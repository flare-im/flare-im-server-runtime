//! Core management permissions and deployment audit scope.
pub const ADMIN_ROOT: &str = "/api/v1/admin";
/// The deployment audit scope, for routes whose signed application is empty.
pub const DEPLOYMENT_SCOPE_APP: &str = "deployment";

/// Permission codes of the Core admin surface, as the management permission catalog names them.
pub mod permission {
    pub const CONVERSATIONS_READ: &str = "core:conversations:read";
    pub const MESSAGES_READ: &str = "core:messages:read";
    pub const MESSAGES_EXPORT: &str = "core:messages:export";
    pub const USERS_READ: &str = "core:users:read";
    pub const USERS_KICK: &str = "core:users:kick";
    pub const APP_READ: &str = "core:app:read";
    pub const APP_KICK: &str = "core:app:kick";
    pub const CAPABILITIES_READ: &str = "core:capabilities:read";
    pub const CAPABILITIES_WRITE: &str = "core:capabilities:write";
    pub const PLUGINS_READ: &str = "core:plugins:read";
    pub const PLUGINS_WRITE: &str = "core:plugins:write";
    /// The plugin registry: packages, version state and deployments serve every application.
    pub const PLUGINS_DEPLOYMENT_WRITE: &str = "core:plugins:deployment:write";
    pub const HOOKS_READ: &str = "core:hooks:read";
    pub const HOOKS_WRITE: &str = "core:hooks:write";
    /// Deployment hooks (`app_id` empty): every application's messages go through them.
    pub const HOOKS_DEPLOYMENT_WRITE: &str = "core:hooks:deployment:write";
    pub const MEDIAS_READ: &str = "core:medias:read";
    pub const MEDIAS_WRITE: &str = "core:medias:write";
    pub const GATEWAY_READ: &str = "core:gateway:read";
    pub const PUSH_READ: &str = "core:push:read";
    pub const PUSH_WRITE: &str = "core:push:write";

    /// Every code, for catalog seeding and bundle checks.
    pub const ALL: &[&str] = &[
        CONVERSATIONS_READ,
        MESSAGES_READ,
        MESSAGES_EXPORT,
        USERS_READ,
        USERS_KICK,
        APP_READ,
        APP_KICK,
        CAPABILITIES_READ,
        CAPABILITIES_WRITE,
        PLUGINS_READ,
        PLUGINS_WRITE,
        PLUGINS_DEPLOYMENT_WRITE,
        HOOKS_READ,
        HOOKS_WRITE,
        HOOKS_DEPLOYMENT_WRITE,
        MEDIAS_READ,
        MEDIAS_WRITE,
        GATEWAY_READ,
        PUSH_READ,
        PUSH_WRITE,
    ];
}
