ALTER TABLE node_executions
    ADD COLUMN IF NOT EXISTS rendered_prompt TEXT,
    ADD COLUMN IF NOT EXISTS attempt_history_json JSONB NOT NULL DEFAULT '[]',
    ADD COLUMN IF NOT EXISTS attempt_history_dropped INTEGER NOT NULL DEFAULT 0;
