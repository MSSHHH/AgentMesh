ALTER TABLE memory_candidates
ADD COLUMN execution_id text;

ALTER TABLE memory_jobs
ADD CONSTRAINT memory_jobs_execution_tenant_key
UNIQUE (id, user_id, project_id, execution_id);

ALTER TABLE memory_sources
ADD CONSTRAINT memory_sources_execution_tenant_key
UNIQUE (id, user_id, project_id, execution_id);

ALTER TABLE memory_candidates
ADD CONSTRAINT memory_candidates_execution_tenant_key
UNIQUE (id, user_id, project_id, execution_id);

ALTER TABLE memory_candidates
ADD CONSTRAINT memory_candidates_job_execution_tenant_fkey
FOREIGN KEY (job_id, user_id, project_id, execution_id)
REFERENCES memory_jobs (id, user_id, project_id, execution_id)
ON DELETE CASCADE;

CREATE TABLE memory_candidate_sources (
  user_id text NOT NULL,
  project_id text NOT NULL,
  candidate_id uuid NOT NULL,
  source_id uuid NOT NULL,
  execution_id text NOT NULL,
  source_order integer NOT NULL CHECK (source_order >= 0),
  PRIMARY KEY (candidate_id, source_id),
  UNIQUE (candidate_id, source_order),
  CONSTRAINT memory_candidate_sources_candidate_execution_tenant_fkey
    FOREIGN KEY (candidate_id, user_id, project_id, execution_id)
    REFERENCES memory_candidates (
      id, user_id, project_id, execution_id
    )
    ON DELETE CASCADE,
  CONSTRAINT memory_candidate_sources_source_execution_tenant_fkey
    FOREIGN KEY (source_id, user_id, project_id, execution_id)
    REFERENCES memory_sources (id, user_id, project_id, execution_id)
    ON DELETE CASCADE
);

CREATE INDEX idx_memory_candidate_sources_tenant
ON memory_candidate_sources (
  user_id, project_id, candidate_id, source_order, source_id
);

CREATE INDEX idx_memory_candidates_tenant_execution
ON memory_candidates (user_id, project_id, execution_id, created_at);

ALTER TABLE memory_versions
ADD COLUMN execution_id text;

CREATE UNIQUE INDEX idx_memory_versions_episode_execution
ON memory_versions (user_id, project_id, execution_id)
WHERE execution_id IS NOT NULL;
