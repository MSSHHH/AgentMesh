ALTER TABLE memory_review_items
ADD COLUMN resolution_reason text;

CREATE TABLE project_memory_deletions (
  user_id text NOT NULL,
  project_id text NOT NULL,
  idempotency_key text NOT NULL UNIQUE,
  deleted_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, project_id),
  CONSTRAINT project_memory_deletions_idempotency_scope CHECK (
    idempotency_key = 'delete:' || user_id || ':' || project_id
  )
);
