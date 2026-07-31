ALTER TABLE memory_jobs
ADD COLUMN workflow_completed_at timestamptz;

UPDATE memory_jobs
SET workflow_completed_at = COALESCE(
  (manifest ->> 'workflowCompletedAt')::timestamptz,
  created_at
);

ALTER TABLE memory_jobs
ALTER COLUMN workflow_completed_at SET NOT NULL;

ALTER TABLE memory_jobs
ALTER COLUMN workflow_completed_at SET DEFAULT now();
