CREATE TABLE IF NOT EXISTS services (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL UNIQUE,
    repo_url   TEXT NOT NULL UNIQUE,
    domain     TEXT NOT NULL UNIQUE, -- e.g. myapp.localhost
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

CREATE TABLE IF NOT EXISTS deployments (
    id             TEXT PRIMARY KEY,
    service_id     TEXT NOT NULL REFERENCES services(id) ON DELETE CASCADE,
    status         TEXT NOT NULL CHECK (status IN (
                       'queued',     -- Accepted by POST /deploy, waiting for active deploy to finish
                       'building',   -- git clone + railpack build
                       'starting',   -- Container created/started, waiting for health check & cutover
                       'live',       -- Actively receiving Caddy traffic
                       'standby',    -- Previous live deployment kept warm during soak for rollback
                       'stopped',    -- Drained and terminated via SIGTERM
                       'failed',     -- Clone, build, start, health check, or soak check failed
                       'superseded'  -- Replaced in queue by a newer push before starting
                   )),
    image_tag      TEXT,
    container_id   TEXT,
    container_name TEXT,
    host_port      INTEGER,         -- Loopback port (127.0.0.1) for host-side health checks
    cutover_at     TEXT,            -- UTC timestamp when Caddy stopped sending new traffic
    error_message  TEXT,
    created_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now')),
    updated_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ', 'now'))
);

-- Only one deployment per service can be live at a time.
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_live_per_service
    ON deployments(service_id)
    WHERE status = 'live';

-- Only one deployment per service can be actively building or starting at a time.
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_active_per_service
    ON deployments(service_id)
    WHERE status IN ('building', 'starting');

-- Only one deployment per service can wait in the queue (latest push supersedes earlier queued pushes).
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_queued_per_service
    ON deployments(service_id)
    WHERE status = 'queued';

-- Only one warm rollback (standby) deployment per service at a time.
CREATE UNIQUE INDEX IF NOT EXISTS idx_one_standby_per_service
    ON deployments(service_id)
    WHERE status = 'standby';
