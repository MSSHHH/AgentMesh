-- Claude Code memory taxonomy: user / project / reference / feedback.
-- Constraints are dropped before remapping rows so legacy values can be
-- migrated, then re-added with the four-type allowlist.
ALTER TABLE memory_entries
DROP CONSTRAINT memory_entries_type_check;

ALTER TABLE memory_candidates
DROP CONSTRAINT memory_candidates_type_check;

-- Map legacy rows. procedural and semantic both become project; a
-- procedural topic that collides with a semantic topic on the same tenant
-- is archived under an 'archived.' topic prefix so the tenant-unique
-- (user_id, project_id, type, topic_key) constraint holds, the more
-- authoritative semantic fact wins, and the procedural history survives.
UPDATE memory_entries AS legacy
SET topic_key = 'archived.' || legacy.topic_key,
    status = 'archived',
    updated_at = now()
FROM memory_entries AS existing
WHERE legacy.user_id = existing.user_id
  AND legacy.project_id = existing.project_id
  AND legacy.type = 'procedural'
  AND existing.type = 'semantic'
  AND legacy.topic_key = existing.topic_key;

UPDATE memory_entries
SET type = 'project'
WHERE type IN ('semantic', 'procedural');

UPDATE memory_entries
SET type = 'feedback'
WHERE type = 'episodic';

UPDATE memory_candidates
SET type = 'project'
WHERE type IN ('semantic', 'procedural');

UPDATE memory_candidates
SET type = 'feedback'
WHERE type = 'episodic';

ALTER TABLE memory_entries
ADD CONSTRAINT memory_entries_type_check
CHECK (type IN ('user', 'project', 'reference', 'feedback'));

ALTER TABLE memory_candidates
ADD CONSTRAINT memory_candidates_type_check
CHECK (type IN ('user', 'project', 'reference', 'feedback'));

-- Description drives query-time relevance (Claude Code frontmatter
-- equivalent). Entries are nullable for migrated rows; candidates default
-- to an empty description and are always written by the extractor.
ALTER TABLE memory_entries
ADD COLUMN description text;

ALTER TABLE memory_candidates
ADD COLUMN description text NOT NULL DEFAULT '';

-- The episode-execution dedup index now guards feedback memories.
ALTER INDEX idx_memory_versions_episode_execution
RENAME TO idx_memory_versions_feedback_execution;

-- Auto-dream consolidation state per project.
ALTER TABLE project_memory_state
ADD COLUMN last_consolidated_at timestamptz;

ALTER TABLE project_memory_state
ADD COLUMN consolidation_revision bigint NOT NULL DEFAULT 0;
