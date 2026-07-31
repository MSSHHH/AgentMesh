CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE memory_jobs (
  id uuid PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  user_id text NOT NULL,
  project_id text NOT NULL,
  execution_id text NOT NULL,
  curator_version text NOT NULL,
  manifest jsonb NOT NULL,
  status text NOT NULL CHECK (
    status IN (
      'pending',
      'processing',
      'retry_scheduled',
      'completed',
      'dead_letter',
      'cancelled'
    )
  ),
  stage text NOT NULL,
  attempt_count integer NOT NULL DEFAULT 0,
  available_at timestamptz NOT NULL DEFAULT now(),
  lease_owner text,
  lease_expires_at timestamptz,
  last_error_code text,
  last_error_message text,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  CONSTRAINT memory_jobs_idempotency_key_matches_request CHECK (
    idempotency_key = project_id || ':' || execution_id || ':' || curator_version
  ),
  CONSTRAINT memory_jobs_logical_request_key UNIQUE (
    project_id,
    execution_id,
    curator_version
  ),
  UNIQUE (id, user_id, project_id)
);

CREATE INDEX idx_memory_jobs_tenant_status
ON memory_jobs (user_id, project_id, status, available_at, created_at);

CREATE INDEX idx_memory_jobs_claim
ON memory_jobs (status, available_at, lease_expires_at, created_at);

CREATE TABLE memory_entries (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  type text NOT NULL CHECK (type IN ('semantic', 'episodic', 'procedural')),
  topic_key text NOT NULL,
  status text NOT NULL CHECK (status IN ('active', 'disputed', 'archived')),
  current_version_id uuid,
  importance double precision NOT NULL CHECK (
    importance >= 0 AND importance <= 1
  ),
  project_revision bigint NOT NULL CHECK (project_revision >= 0),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (user_id, project_id, type, topic_key),
  UNIQUE (id, user_id, project_id)
);

CREATE INDEX idx_memory_entries_tenant_status
ON memory_entries (user_id, project_id, status, type, topic_key);

CREATE TABLE memory_versions (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  memory_id uuid NOT NULL,
  version_no integer NOT NULL CHECK (version_no >= 1),
  content text NOT NULL CHECK (length(content) > 0),
  structured_value jsonb NOT NULL DEFAULT '{}',
  confidence double precision NOT NULL CHECK (
    confidence >= 0 AND confidence <= 1
  ),
  authority_rank integer NOT NULL CHECK (
    authority_rank >= 0 AND authority_rank <= 100
  ),
  valid_from timestamptz NOT NULL,
  valid_to timestamptz,
  supersedes_version_id uuid,
  curator_version text NOT NULL,
  search_text text NOT NULL,
  lexical_document tsvector NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (memory_id, version_no),
  UNIQUE (id, user_id, project_id),
  CHECK (valid_to IS NULL OR valid_to >= valid_from),
  CONSTRAINT memory_versions_memory_tenant_fkey
    FOREIGN KEY (memory_id, user_id, project_id)
    REFERENCES memory_entries (id, user_id, project_id)
    ON DELETE CASCADE,
  CONSTRAINT memory_versions_supersedes_tenant_fkey
    FOREIGN KEY (supersedes_version_id, user_id, project_id)
    REFERENCES memory_versions (id, user_id, project_id)
    ON DELETE SET NULL (supersedes_version_id)
);

ALTER TABLE memory_entries
ADD CONSTRAINT memory_entries_current_version_tenant_fkey
FOREIGN KEY (current_version_id, user_id, project_id)
REFERENCES memory_versions (id, user_id, project_id)
ON DELETE SET NULL (current_version_id);

CREATE INDEX idx_memory_versions_tenant_memory
ON memory_versions (user_id, project_id, memory_id, created_at DESC);

CREATE INDEX idx_memory_versions_lexical_document
ON memory_versions USING gin (lexical_document);

CREATE TABLE memory_embeddings (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  version_id uuid NOT NULL,
  generation integer NOT NULL,
  model text NOT NULL,
  dimension integer NOT NULL,
  embedding vector NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (version_id, generation),
  UNIQUE (id, user_id, project_id),
  CONSTRAINT memory_embeddings_version_tenant_fkey
    FOREIGN KEY (version_id, user_id, project_id)
    REFERENCES memory_versions (id, user_id, project_id)
    ON DELETE CASCADE
);

CREATE INDEX idx_memory_embeddings_tenant_generation
ON memory_embeddings (user_id, project_id, generation, version_id);

CREATE TABLE memory_sources (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  source_type text NOT NULL CHECK (
    source_type IN (
      'user_confirmation',
      'platform_execution',
      'automated_test',
      'build_result',
      'project_document',
      'artifact',
      'handoff',
      'agent_output'
    )
  ),
  execution_id text,
  node_id text,
  artifact_id text,
  logical_path text,
  content_hash text NOT NULL,
  evidence_excerpt text,
  observed_at timestamptz NOT NULL,
  authority_rank integer NOT NULL CHECK (
    authority_rank >= 0 AND authority_rank <= 100
  ),
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (id, user_id, project_id)
);

CREATE INDEX idx_memory_sources_tenant_execution
ON memory_sources (user_id, project_id, execution_id, created_at);

CREATE TABLE memory_version_sources (
  user_id text NOT NULL,
  project_id text NOT NULL,
  version_id uuid NOT NULL,
  source_id uuid NOT NULL,
  PRIMARY KEY (version_id, source_id),
  CONSTRAINT memory_version_sources_version_tenant_fkey
    FOREIGN KEY (version_id, user_id, project_id)
    REFERENCES memory_versions (id, user_id, project_id)
    ON DELETE CASCADE,
  CONSTRAINT memory_version_sources_source_tenant_fkey
    FOREIGN KEY (source_id, user_id, project_id)
    REFERENCES memory_sources (id, user_id, project_id)
    ON DELETE CASCADE
);

CREATE INDEX idx_memory_version_sources_tenant
ON memory_version_sources (user_id, project_id, source_id, version_id);

CREATE TABLE memory_candidates (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  job_id uuid NOT NULL,
  type text NOT NULL CHECK (type IN ('semantic', 'episodic', 'procedural')),
  topic_key text NOT NULL,
  normalized_content text NOT NULL,
  structured_value jsonb NOT NULL DEFAULT '{}',
  confidence double precision NOT NULL CHECK (
    confidence >= 0 AND confidence <= 1
  ),
  proposed_operation text NOT NULL,
  status text NOT NULL CHECK (
    status IN ('pending', 'accepted', 'ignored', 'rejected', 'review')
  ),
  decision text,
  decision_reason text,
  created_at timestamptz NOT NULL DEFAULT now(),
  decided_at timestamptz,
  UNIQUE (id, user_id, project_id),
  CONSTRAINT memory_candidates_job_tenant_fkey
    FOREIGN KEY (job_id, user_id, project_id)
    REFERENCES memory_jobs (id, user_id, project_id)
    ON DELETE CASCADE
);

CREATE INDEX idx_memory_candidates_tenant_status
ON memory_candidates (user_id, project_id, status, job_id, created_at);

CREATE TABLE memory_review_items (
  id uuid PRIMARY KEY,
  user_id text NOT NULL,
  project_id text NOT NULL,
  memory_id uuid REFERENCES memory_entries(id) ON DELETE CASCADE,
  candidate_id uuid NOT NULL REFERENCES memory_candidates(id) ON DELETE CASCADE,
  current_version_id uuid REFERENCES memory_versions(id) ON DELETE SET NULL,
  reason text NOT NULL,
  evidence jsonb NOT NULL DEFAULT '[]',
  status text NOT NULL DEFAULT 'pending' CHECK (
    status IN ('pending', 'approved', 'rejected', 'corrected')
  ),
  resolution text,
  resolved_by_user_id text,
  created_at timestamptz NOT NULL DEFAULT now(),
  resolved_at timestamptz,
  UNIQUE (id, user_id, project_id),
  CONSTRAINT memory_review_items_memory_tenant_fkey
    FOREIGN KEY (memory_id, user_id, project_id)
    REFERENCES memory_entries (id, user_id, project_id)
    ON DELETE CASCADE,
  CONSTRAINT memory_review_items_candidate_tenant_fkey
    FOREIGN KEY (candidate_id, user_id, project_id)
    REFERENCES memory_candidates (id, user_id, project_id)
    ON DELETE CASCADE,
  CONSTRAINT memory_review_items_current_version_tenant_fkey
    FOREIGN KEY (current_version_id, user_id, project_id)
    REFERENCES memory_versions (id, user_id, project_id)
    ON DELETE SET NULL (current_version_id)
);

CREATE INDEX idx_memory_review_items_tenant_status
ON memory_review_items (user_id, project_id, status, created_at);

CREATE TABLE project_memory_state (
  user_id text NOT NULL,
  project_id text NOT NULL,
  current_revision bigint NOT NULL DEFAULT 0 CHECK (current_revision >= 0),
  embedding_generation integer NOT NULL DEFAULT 1 CHECK (
    embedding_generation >= 1
  ),
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, project_id)
);

CREATE INDEX idx_project_memory_state_tenant
ON project_memory_state (user_id, project_id);
