-- Notification platform schema: preferences/devices, templates, scheduled jobs.

CREATE TABLE IF NOT EXISTS user_notification_preferences (
    user_id VARCHAR(64) PRIMARY KEY,
    email_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    sms_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    push_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    inapp_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    category_opt_outs JSONB NOT NULL DEFAULT '[]',
    dnd_start_time TIME,
    dnd_end_time TIME,
    timezone VARCHAR(64) NOT NULL DEFAULT 'UTC',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS user_device_tokens (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id VARCHAR(64) NOT NULL,
    device_token TEXT NOT NULL UNIQUE,
    platform VARCHAR(16) NOT NULL CHECK (platform IN ('IOS', 'ANDROID', 'WEB')),
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_device_tokens_user_active
    ON user_device_tokens(user_id) WHERE is_active = TRUE;

CREATE TABLE IF NOT EXISTS templates (
    template_id VARCHAR(128) NOT NULL,
    locale VARCHAR(16) NOT NULL,
    subject TEXT,
    body_text TEXT NOT NULL,
    body_html TEXT,
    version INT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (template_id, locale)
);

CREATE TABLE IF NOT EXISTS scheduled_jobs (
    id VARCHAR(64) PRIMARY KEY,
    notification_id VARCHAR(64) NOT NULL,
    payload JSONB NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    cron_expr VARCHAR(128),
    next_run_at TIMESTAMPTZ NOT NULL,
    last_run_at TIMESTAMPTZ,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING','DONE','FAILED')),
    attempts INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_due
    ON scheduled_jobs(next_run_at) WHERE status = 'PENDING';

-- Orchestrator routing tables: budgets, affinity, cohorts.

CREATE TABLE IF NOT EXISTS channel_budgets (
    channel VARCHAR(16) PRIMARY KEY,
    daily_budget_usd NUMERIC(12,2) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
INSERT INTO channel_budgets (channel, daily_budget_usd) VALUES
    ('IN_APP', 1000000.00),
    ('PUSH',   100.00),
    ('EMAIL',  300.00),
    ('SMS',    300.00)
ON CONFLICT (channel) DO NOTHING;

CREATE TABLE IF NOT EXISTS user_channel_affinity (
    user_id VARCHAR(64) NOT NULL,
    channel VARCHAR(16) NOT NULL,
    ema_score DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    interactions INT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, channel)
);
CREATE INDEX IF NOT EXISTS idx_affinity_user ON user_channel_affinity(user_id);

CREATE TABLE IF NOT EXISTS user_cohorts (
    user_id VARCHAR(64) PRIMARY KEY,
    cohort VARCHAR(32) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS cohort_policies (
    cohort VARCHAR(32) PRIMARY KEY,
    channel_order JSONB NOT NULL
);
INSERT INTO cohort_policies (cohort, channel_order) VALUES
    ('mobile_first', '["IN_APP","PUSH","EMAIL","SMS"]'),
    ('web_heavy',    '["IN_APP","EMAIL","PUSH","SMS"]'),
    ('low_data',     '["IN_APP","SMS","PUSH","EMAIL"]'),
    ('default',      '["IN_APP","PUSH","EMAIL","SMS"]')
ON CONFLICT (cohort) DO NOTHING;

-- Seed templates used by the smoke test.
INSERT INTO templates (template_id, locale, subject, body_text, body_html) VALUES
('payment_success_v2', 'en-US', 'Payment received: {{amount}}',
 'Hi {{user_name}}, we received your payment of {{amount}} ({{txn_id}}).',
 '<p>Hi {{user_name}}, we received your payment of <b>{{amount}}</b> ({{txn_id}}).</p>'),
('welcome', 'en-US', 'Welcome aboard',
 'Welcome {{user_name}}! Your account is ready.',
 '<p>Welcome {{user_name}}! Your account is ready.</p>')
ON CONFLICT (template_id, locale) DO NOTHING;
