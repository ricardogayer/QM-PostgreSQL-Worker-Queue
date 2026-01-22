-- Adiciona campos para controle de retry e detecção de jobs órfãos
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS retry_count INTEGER DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_retries INTEGER DEFAULT 3;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS locked_at TIMESTAMP;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS locked_by TEXT;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS error_message TEXT;

-- Índice para buscar jobs órfãos (processing há muito tempo)
CREATE INDEX IF NOT EXISTS idx_jobs_orphaned ON jobs (status, locked_at) WHERE status = 'processing';
