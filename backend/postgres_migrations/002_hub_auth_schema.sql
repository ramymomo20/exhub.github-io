-- Auth schema for the IOSCA Hub: Discord OAuth + Steam OpenID login, multi-identity
-- linking, and DM-approved Steam linking. Referenced by app/auth.py, app/main.py's
-- auth routes, app/player_registration.py, and ios_bot/tasks.py's
-- _deliver_pending_hub_auth_dms (which reads/writes hub_auth_link_challenges directly
-- from the bot, so its column names must stay in sync with this table).

CREATE TABLE IF NOT EXISTS __HUB_SCHEMA__.hub_auth_users (
    user_id BIGSERIAL PRIMARY KEY,
    display_name VARCHAR(255) NULL,
    primary_discord_id VARCHAR(32) NULL,
    primary_steam_id VARCHAR(32) NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_login_at TIMESTAMP NULL
);

CREATE TABLE IF NOT EXISTS __HUB_SCHEMA__.hub_auth_identities (
    identity_id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES __HUB_SCHEMA__.hub_auth_users (user_id) ON DELETE CASCADE,
    provider VARCHAR(32) NOT NULL,
    provider_subject VARCHAR(64) NOT NULL,
    display_name VARCHAR(255) NULL,
    avatar_url TEXT NULL,
    profile_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_primary BOOLEAN NOT NULL DEFAULT FALSE,
    linked_at TIMESTAMP NOT NULL DEFAULT NOW(),
    last_login_at TIMESTAMP NULL,
    UNIQUE (provider, provider_subject)
);
CREATE INDEX IF NOT EXISTS idx_hub_auth_identities_user ON __HUB_SCHEMA__.hub_auth_identities (user_id);

CREATE TABLE IF NOT EXISTS __HUB_SCHEMA__.hub_auth_sessions (
    session_id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES __HUB_SCHEMA__.hub_auth_users (user_id) ON DELETE CASCADE,
    token_hash VARCHAR(64) NOT NULL UNIQUE,
    ip_address VARCHAR(64) NULL,
    user_agent TEXT NULL,
    expires_at TIMESTAMP NOT NULL,
    last_seen_at TIMESTAMP NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_hub_auth_sessions_user ON __HUB_SCHEMA__.hub_auth_sessions (user_id);
CREATE INDEX IF NOT EXISTS idx_hub_auth_sessions_expires ON __HUB_SCHEMA__.hub_auth_sessions (expires_at);

CREATE TABLE IF NOT EXISTS __HUB_SCHEMA__.hub_auth_link_challenges (
    challenge_id BIGSERIAL PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES __HUB_SCHEMA__.hub_auth_users (user_id) ON DELETE CASCADE,
    action VARCHAR(64) NOT NULL,
    provider VARCHAR(32) NOT NULL,
    provider_subject VARCHAR(64) NOT NULL,
    display_name VARCHAR(255) NULL,
    avatar_url TEXT NULL,
    profile_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    target_discord_id VARCHAR(32) NULL,
    challenge_token_hash VARCHAR(64) NOT NULL UNIQUE,
    challenge_token_plain VARCHAR(128) NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'pending',
    dm_sent_at TIMESTAMP NULL,
    expires_at TIMESTAMP NOT NULL,
    approved_at TIMESTAMP NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_hub_auth_link_challenges_user ON __HUB_SCHEMA__.hub_auth_link_challenges (user_id);
CREATE INDEX IF NOT EXISTS idx_hub_auth_link_challenges_pending ON __HUB_SCHEMA__.hub_auth_link_challenges (status, expires_at);
