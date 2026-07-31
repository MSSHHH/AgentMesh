ALTER TABLE memory_jobs
ADD COLUMN stage_timings jsonb NOT NULL DEFAULT '{}';
