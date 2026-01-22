package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"consume/internal/db"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	databaseURL = "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"

	// Configurações do worker
	jobTimeout          = 60 * time.Second  // Timeout máximo para processar um job
	orphanCheckInterval = 30 * time.Second  // Intervalo para verificar jobs órfãos
	orphanThreshold     = "2 minutes"       // Jobs processing há mais tempo são considerados órfãos
	pollInterval        = 1 * time.Second   // Intervalo de polling quando fila vazia
	processingTime      = 10 * time.Second  // Tempo simulado de processamento
)

type JobPayload struct {
	ID        string    `json:"id"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
	Sequence  int       `json:"sequence"`
}

type Worker struct {
	id       string
	pool     *pgxpool.Pool
	wg       sync.WaitGroup
	shutdown chan struct{}
	done     chan struct{}
}

func NewWorker(pool *pgxpool.Pool) *Worker {
	return &Worker{
		id:       uuid.New().String()[:8],
		pool:     pool,
		shutdown: make(chan struct{}),
		done:     make(chan struct{}),
	}
}

func main() {
	// Configurar logger estruturado
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	slog.Info("Iniciando worker")

	// Executar migrations
	if err := runMigrations(); err != nil {
		slog.Error("Erro ao executar migrations", "error", err)
		os.Exit(1)
	}

	// Criar pool de conexões (necessário para transações)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		slog.Error("Erro ao criar pool de conexões", "error", err)
		os.Exit(1)
	}
	defer pool.Close()

	slog.Info("Pool de conexões estabelecido")

	// Criar e iniciar worker
	worker := NewWorker(pool)
	worker.Start(ctx)

	// Aguardar sinais de shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigChan
	slog.Info("Recebido sinal de shutdown", "signal", sig, "worker_id", worker.id)

	// Graceful shutdown
	worker.Shutdown()

	slog.Info("Worker finalizado com sucesso", "worker_id", worker.id)
}

func (w *Worker) Start(ctx context.Context) {
	slog.Info("Worker iniciado", "worker_id", w.id)

	// Goroutine principal para processar jobs
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.processLoop(ctx)
	}()

	// Goroutine para recuperar jobs órfãos
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		w.orphanRecoveryLoop(ctx)
	}()
}

func (w *Worker) Shutdown() {
	slog.Info("Iniciando graceful shutdown...", "worker_id", w.id)

	// Sinaliza para as goroutines pararem
	close(w.shutdown)

	// Aguarda todas as goroutines terminarem (com timeout)
	done := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		slog.Info("Todas as goroutines finalizadas", "worker_id", w.id)
	case <-time.After(jobTimeout + 5*time.Second):
		slog.Warn("Timeout aguardando goroutines finalizarem", "worker_id", w.id)
	}
}

func (w *Worker) processLoop(ctx context.Context) {
	for {
		select {
		case <-w.shutdown:
			slog.Info("Process loop recebeu sinal de shutdown", "worker_id", w.id)
			return
		default:
			w.processNextJob(ctx)
		}
	}
}

func (w *Worker) orphanRecoveryLoop(ctx context.Context) {
	ticker := time.NewTicker(orphanCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-w.shutdown:
			slog.Info("Orphan recovery loop recebeu sinal de shutdown", "worker_id", w.id)
			return
		case <-ticker.C:
			w.recoverOrphanedJobs(ctx)
		}
	}
}

func (w *Worker) processNextJob(ctx context.Context) {
	// Criar contexto com timeout para o job
	jobCtx, cancel := context.WithTimeout(ctx, jobTimeout)
	defer cancel()

	// Iniciar transação
	tx, err := w.pool.Begin(jobCtx)
	if err != nil {
		slog.Error("Erro ao iniciar transação", "error", err, "worker_id", w.id)
		time.Sleep(pollInterval)
		return
	}

	// Garantir rollback em caso de erro
	committed := false
	defer func() {
		if !committed {
			if rbErr := tx.Rollback(context.Background()); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
				slog.Error("Erro ao fazer rollback", "error", rbErr, "worker_id", w.id)
			}
		}
	}()

	queries := db.New(tx)

	// Buscar e travar próximo job
	lockedBy := pgtype.Text{String: w.id, Valid: true}
	job, err := queries.FetchAndLockJob(jobCtx, lockedBy)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Fila vazia - commit a transação vazia e aguardar
			tx.Commit(jobCtx)
			committed = true
			time.Sleep(pollInterval)
			return
		}
		slog.Error("Erro ao buscar job", "error", err, "worker_id", w.id)
		time.Sleep(pollInterval)
		return
	}

	slog.Info("Job adquirida",
		"worker_id", w.id,
		"job_id", job.ID,
		"retry_count", job.RetryCount.Int32,
	)

	// Processar o job
	if err := w.processJob(jobCtx, job); err != nil {
		// Erro no processamento - decidir entre retry ou falha
		w.handleJobError(jobCtx, queries, job, err)

		// Commit das alterações (marca como failed ou pending para retry)
		if err := tx.Commit(jobCtx); err != nil {
			slog.Error("Erro ao commit após falha do job", "error", err, "worker_id", w.id, "job_id", job.ID)
			return
		}
		committed = true
		return
	}

	// Marcar como concluída
	if err := queries.MarkJobCompleted(jobCtx, job.ID); err != nil {
		slog.Error("Erro ao marcar job como concluída", "error", err, "worker_id", w.id, "job_id", job.ID)
		return
	}

	// Commit da transação
	if err := tx.Commit(jobCtx); err != nil {
		slog.Error("Erro ao commit transação", "error", err, "worker_id", w.id, "job_id", job.ID)
		return
	}
	committed = true

	slog.Info("Job concluída com sucesso",
		"worker_id", w.id,
		"job_id", job.ID,
	)
}

func (w *Worker) processJob(ctx context.Context, job db.Job) error {
	// Deserializar payload
	var payload JobPayload
	if err := json.Unmarshal(job.Payload, &payload); err != nil {
		return fmt.Errorf("erro ao deserializar payload: %w", err)
	}

	slog.Info("Processando job",
		"worker_id", w.id,
		"job_id", job.ID,
		"payload_id", payload.ID,
		"message", payload.Message,
	)

	// Simular processamento com verificação de cancelamento
	select {
	case <-ctx.Done():
		return fmt.Errorf("processamento cancelado: %w", ctx.Err())
	case <-time.After(processingTime):
		// Processamento concluído com sucesso
	}

	// Aqui você adicionaria a lógica real de processamento
	// Se ocorrer um erro, retorne-o para que seja tratado adequadamente

	return nil
}

func (w *Worker) handleJobError(ctx context.Context, queries *db.Queries, job db.Job, jobErr error) {
	errorMsg := pgtype.Text{String: jobErr.Error(), Valid: true}
	maxRetries := job.MaxRetries.Int32
	if !job.MaxRetries.Valid {
		maxRetries = 3 // valor padrão
	}

	if job.RetryCount.Int32 >= maxRetries {
		// Máximo de retries atingido - marcar como failed
		if err := queries.MarkJobFailed(ctx, db.MarkJobFailedParams{
			ID:           job.ID,
			ErrorMessage: errorMsg,
		}); err != nil {
			slog.Error("Erro ao marcar job como failed",
				"error", err,
				"worker_id", w.id,
				"job_id", job.ID,
			)
			return
		}
		slog.Warn("Job marcada como failed após máximo de retries",
			"worker_id", w.id,
			"job_id", job.ID,
			"retry_count", job.RetryCount.Int32,
			"max_retries", maxRetries,
			"error", jobErr.Error(),
		)
	} else {
		// Ainda tem retries disponíveis - voltar para pending
		if err := queries.MarkJobForRetry(ctx, db.MarkJobForRetryParams{
			ID:           job.ID,
			ErrorMessage: errorMsg,
		}); err != nil {
			slog.Error("Erro ao marcar job para retry",
				"error", err,
				"worker_id", w.id,
				"job_id", job.ID,
			)
			return
		}
		slog.Warn("Job marcada para retry",
			"worker_id", w.id,
			"job_id", job.ID,
			"retry_count", job.RetryCount.Int32+1,
			"max_retries", maxRetries,
			"error", jobErr.Error(),
		)
	}
}

func (w *Worker) recoverOrphanedJobs(ctx context.Context) {
	queries := db.New(w.pool)

	// Converter threshold para pgtype.Interval
	interval := pgtype.Interval{
		Microseconds: int64(2 * time.Minute / time.Microsecond),
		Valid:        true,
	}

	recoveredJobs, err := queries.RecoverOrphanedJobs(ctx, interval)
	if err != nil {
		slog.Error("Erro ao recuperar jobs órfãos", "error", err, "worker_id", w.id)
		return
	}

	for _, job := range recoveredJobs {
		status := "pending (retry)"
		if job.Status.String == "failed" {
			status = "failed (max retries)"
		}
		slog.Info("Job órfão recuperado",
			"worker_id", w.id,
			"job_id", job.ID,
			"new_status", status,
			"retry_count", job.RetryCount.Int32,
		)
	}

	if len(recoveredJobs) > 0 {
		slog.Info("Jobs órfãos recuperados", "count", len(recoveredJobs), "worker_id", w.id)
	}
}

func runMigrations() error {
	slog.Info("Executando migrations do banco de dados")

	m, err := migrate.New(
		"file://migrations",
		databaseURL,
	)
	if err != nil {
		return fmt.Errorf("erro ao criar instância de migrate: %w", err)
	}
	defer m.Close()

	// Tentar executar migrations (ignorar se já estiver atualizado)
	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("erro ao executar migrations: %w", err)
	}

	slog.Info("Migrations executadas com sucesso")
	return nil
}
