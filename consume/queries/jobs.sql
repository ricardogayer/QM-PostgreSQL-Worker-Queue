-- name: FetchAndLockJob :one
-- Busca e trava o próximo job pendente, registrando quem travou e quando
UPDATE jobs
SET status = 'processing',
    updated_at = NOW(),
    locked_at = NOW(),
    locked_by = $1
WHERE id = (
    SELECT id FROM jobs
    WHERE status = 'pending'
    ORDER BY id ASC
    FOR UPDATE SKIP LOCKED
    LIMIT 1
)
RETURNING *;

-- name: MarkJobCompleted :exec
-- Marca job como concluído e limpa os campos de lock
UPDATE jobs
SET status = 'completed',
    updated_at = NOW(),
    locked_at = NULL,
    locked_by = NULL
WHERE id = $1;

-- name: MarkJobFailed :exec
-- Marca job como falho com mensagem de erro
UPDATE jobs
SET status = 'failed',
    updated_at = NOW(),
    locked_at = NULL,
    locked_by = NULL,
    error_message = $2
WHERE id = $1;

-- name: MarkJobForRetry :exec
-- Volta o job para pending incrementando o contador de retry
UPDATE jobs
SET status = 'pending',
    updated_at = NOW(),
    locked_at = NULL,
    locked_by = NULL,
    retry_count = retry_count + 1,
    error_message = $2
WHERE id = $1;

-- name: RecoverOrphanedJobs :many
-- Recupera jobs que ficaram travados por mais tempo que o timeout especificado
-- Jobs com retry_count >= max_retries são marcados como failed
-- Jobs com retry_count < max_retries voltam para pending
UPDATE jobs
SET status = CASE
        WHEN retry_count >= max_retries THEN 'failed'
        ELSE 'pending'
    END,
    updated_at = NOW(),
    locked_at = NULL,
    locked_by = NULL,
    retry_count = CASE
        WHEN retry_count >= max_retries THEN retry_count
        ELSE retry_count + 1
    END,
    error_message = CASE
        WHEN retry_count >= max_retries THEN 'Max retries exceeded - job orphaned'
        ELSE 'Job recovered from orphaned state'
    END
WHERE status = 'processing'
  AND locked_at < NOW() - $1::INTERVAL
RETURNING *;

-- name: ReleaseJobLock :exec
-- Libera o lock do job voltando para pending (usado no rollback)
UPDATE jobs
SET status = 'pending',
    updated_at = NOW(),
    locked_at = NULL,
    locked_by = NULL
WHERE id = $1 AND locked_by = $2;

-- name: GetJobStats :one
-- Retorna estatísticas da fila
SELECT
    COUNT(*) FILTER (WHERE status = 'pending') as pending_count,
    COUNT(*) FILTER (WHERE status = 'processing') as processing_count,
    COUNT(*) FILTER (WHERE status = 'completed') as completed_count,
    COUNT(*) FILTER (WHERE status = 'failed') as failed_count
FROM jobs;
