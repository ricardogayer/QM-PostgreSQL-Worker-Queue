package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"publish/internal/db"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const databaseURL = "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"

type JobPayload struct {
	ID        string    `json:"id"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
	Sequence  int       `json:"sequence"`
}

func main() {
	// Configurar logger estruturado
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	slog.Info("Iniciando publicador de jobs")

	// Executar migrations
	if err := runMigrations(); err != nil {
		slog.Error("Erro ao executar migrations", "error", err)
		os.Exit(1)
	}

	// Conectar ao banco
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		slog.Error("Erro ao conectar ao banco de dados", "error", err)
		os.Exit(1)
	}
	defer conn.Close(ctx)

	slog.Info("Conexão com banco de dados estabelecida")

	// Criar queries
	queries := db.New(conn)

	// Publicar 10 jobs
	slog.Info("Iniciando publicação de jobs")
	for i := 1; i <= 10; i++ {
		payload := JobPayload{
			ID:        uuid.New().String(),
			Message:   fmt.Sprintf("Job %d de 10", i),
			Timestamp: time.Now(),
			Sequence:  i,
		}

		payloadJSON, err := json.Marshal(payload)
		if err != nil {
			slog.Error("Erro ao serializar payload", "error", err, "sequence", i)
			continue
		}

		job, err := queries.InsertJob(ctx, payloadJSON)
		if err != nil {
			slog.Error("Erro ao inserir job", "error", err, "sequence", i)
			continue
		}

		slog.Info("Job publicada com sucesso",
			"job_id", job.ID,
			"sequence", i,
			"payload_id", payload.ID,
		)
	}

	slog.Info("Publicação concluída", "total_jobs", 10)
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

	if err == migrate.ErrNoChange {
		slog.Info("Migrations já estão atualizadas")
	} else {
		slog.Info("Migrations executadas com sucesso")
	}

	return nil
}
