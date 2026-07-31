CREATE TABLE embedding_generation_lifecycle (
  generation integer PRIMARY KEY CHECK (generation >= 1),
  last_activated_at timestamptz,
  last_deactivated_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO embedding_generation_lifecycle (
  generation,
  last_activated_at,
  last_deactivated_at
)
SELECT DISTINCT embedding_generation, now(), NULL::timestamptz
FROM project_memory_state
ON CONFLICT (generation) DO NOTHING;
