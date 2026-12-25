CREATE TABLE tenants (
  id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name         text NOT NULL UNIQUE,
  rate_per_sec double precision NOT NULL CHECK (rate_per_sec >= 0),
  burst        integer NOT NULL CHECK (burst >= 1),
  daily_quota  bigint  NOT NULL DEFAULT 0 CHECK (daily_quota >= 0), -- 0 means no quota
  active       boolean NOT NULL DEFAULT true,
  created_at   timestamptz NOT NULL DEFAULT now()
);

-- Only a SHA-256 hash of each key is stored. The key itself is shown once, when it is created.
CREATE TABLE api_keys (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id  uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  key_hash   char(64) NOT NULL UNIQUE,
  label      text NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL DEFAULT now(),
  revoked_at timestamptz
);
CREATE INDEX api_keys_tenant ON api_keys(tenant_id);

CREATE TABLE routes (
  prefix       text PRIMARY KEY CHECK (prefix LIKE '/%'),
  upstream     text NOT NULL,
  strip_prefix boolean NOT NULL DEFAULT true,
  timeout_ms   integer NOT NULL DEFAULT 10000 CHECK (timeout_ms > 0)
);

CREATE TABLE usage_hourly (
  tenant_id    uuid NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
  hour         timestamptz NOT NULL,
  route        text NOT NULL,
  status_class smallint NOT NULL, -- 2 = 2xx, 4 = 4xx, 5 = 5xx
  requests     bigint NOT NULL,
  bytes_out    bigint NOT NULL,
  latency_ms   double precision NOT NULL, -- sum, divide by requests for the average
  PRIMARY KEY (tenant_id, hour, route, status_class)
);

-- Batches already added to usage_hourly. A batch that arrives twice is counted once.
CREATE TABLE usage_batches (
  batch_id     uuid PRIMARY KEY,
  processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX usage_batches_time ON usage_batches(processed_at);
