# Worker Queue com PostgreSQL

Sistema completo de fila de mensagens (message queue) implementado com PostgreSQL, utilizando o padrão `FOR UPDATE SKIP LOCKED` para processamento concorrente e distribuído de jobs.

## 📋 Índice

- [Visão Geral](#-visão-geral)
- [Princípios e Conceitos](#-princípios-e-conceitos)
- [Arquitetura do Sistema](#-arquitetura-do-sistema)
- [Como os Programas Funcionam em Conjunto](#-como-os-programas-funcionam-em-conjunto)
- [Estrutura da Tabela](#-estrutura-da-tabela)
- [Por que PostgreSQL como Queue?](#-por-que-postgresql-como-queue)
- [Instalação e Uso](#-instalação-e-uso)

---

## 🎯 Visão Geral

Este projeto demonstra como **substituir sistemas de mensageria tradicionais (RabbitMQ, Kafka, etc.) pelo PostgreSQL**, aproveitando recursos nativos do banco para criar uma fila de jobs robusta e confiável.

### Componentes

1. **Publisher** ([publish/](publish/)) - Publica jobs na fila
2. **Consumer** ([consume/](consume/)) - Processa jobs da fila com workers concorrentes

---

## 🧠 Princípios e Conceitos

### 1. FOR UPDATE SKIP LOCKED

O coração desta implementação é a cláusula `FOR UPDATE SKIP LOCKED` do PostgreSQL:

```sql
SELECT id FROM jobs
WHERE status = 'pending'
ORDER BY id ASC
FOR UPDATE SKIP LOCKED
LIMIT 1
```

**Como funciona:**

- `FOR UPDATE`: Trava a linha selecionada para garantir exclusividade
- `SKIP LOCKED`: Pula linhas já travadas por outros workers
- **Resultado**: Múltiplos workers podem consultar simultaneamente sem colisões

### 2. Modelo de Fila FIFO

Jobs são processadas na ordem de inserção (First In, First Out):

```
┌─────────┬─────────────┬──────────────┐
│ Job ID  │   Status    │  Worker      │
├─────────┼─────────────┼──────────────┤
│   1     │  completed  │  worker-a    │
│   2     │  processing │  worker-b    │  ← Travada
│   3     │  pending    │  -           │  ← Próxima
│   4     │  pending    │  -           │
└─────────┴─────────────┴──────────────┘
```

### 3. Garantias Transacionais (ACID)

Todas as operações são transacionais:

```go
tx.Begin()
  ├─ FetchAndLockJob()     // Busca e trava
  ├─ ProcessJob()          // Processa
  └─ MarkJobCompleted()    // Marca como concluída
tx.Commit()                 // Tudo ou nada
```

**Vantagens:**
- Se o worker cair antes do commit, a job volta para `pending` automaticamente
- Dados e jobs podem ser manipulados atomicamente na mesma transação

### 4. Mecanismo de Retry com Exponential Backoff

Sistema inteligente de recuperação de falhas:

```
Job falha → retry_count++

retry_count < max_retries?
  ├─ SIM → status = 'pending' (tenta novamente)
  └─ NÃO → status = 'failed' (desiste)
```

### 5. Proteção Contra Jobs Órfãs

Workers podem cair inesperadamente. Uma goroutine monitora jobs "órfãs":

```go
// A cada 30 segundos
SELECT * FROM jobs
WHERE status = 'processing'
  AND locked_at < NOW() - INTERVAL '2 minutes'

// Recupera automaticamente
```

---

## 🏗 Arquitetura do Sistema

```
┌──────────────────────────────────────────────────────────────┐
│                       PostgreSQL                             │
│  ┌────────────────────────────────────────────────────────┐  │
│  │              Tabela: jobs                              │  │
│  │  ┌──────┬─────────┬───────┬──────────┬───────────┐    │  │
│  │  │  id  │ payload │status │locked_by │locked_at  │    │  │
│  │  ├──────┼─────────┼───────┼──────────┼───────────┤    │  │
│  │  │  1   │ {...}   │ done  │   -      │    -      │    │  │
│  │  │  2   │ {...}   │ proc  │worker-a  │ 10:30:15  │◄───┼──── Worker A travou
│  │  │  3   │ {...}   │ pend  │   -      │    -      │    │  │
│  │  └──────┴─────────┴───────┴──────────┴───────────┘    │  │
│  │                                                         │  │
│  │  Índice: idx_jobs_status_id (status, id)              │  │
│  └────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────┘
         ▲                           ▲                ▲
         │                           │                │
    ┌────┴────┐                 ┌────┴────┐      ┌────┴────┐
    │Publisher│                 │Worker A │      │Worker B │
    │         │                 │         │      │         │
    │ Insere  │                 │  Busca  │      │  Busca  │
    │  Jobs   │                 │  e      │      │  e      │
    │         │                 │ Processa│      │ Processa│
    └─────────┘                 └─────────┘      └─────────┘
```

### Fluxo de Dados

```
1. Publisher                          2. Consumer
   ↓                                     ↓
INSERT INTO jobs                    BEGIN TRANSACTION
  payload: {...}                       ↓
  status: 'pending'                 SELECT ... FOR UPDATE SKIP LOCKED
   ↓                                    ↓
Job entra na fila                   UPDATE status = 'processing'
                                       ↓
                                    Processa Job
                                       ↓
                                    UPDATE status = 'completed'
                                       ↓
                                    COMMIT
```

---

## 🔄 Como os Programas Funcionam em Conjunto

### Publisher ([publish/main.go](publish/main.go))

**Responsabilidade**: Criar e inserir jobs na fila

**Funcionamento**:
1. Conecta ao PostgreSQL
2. Executa migrations (cria tabela se não existir)
3. Cria 10 jobs com payloads JSON:
   ```json
   {
     "id": "uuid-v4",
     "message": "Job 1 de 10",
     "timestamp": "2026-01-21T10:30:00Z",
     "sequence": 1
   }
   ```
4. Insere cada job com status `pending`
5. Finaliza

**SQL executado**:
```sql
INSERT INTO jobs (payload, status)
VALUES ($1, 'pending')
RETURNING *;
```

### Consumer ([consume/main.go](consume/main.go))

**Responsabilidade**: Processar jobs da fila de forma concorrente e resiliente

**Funcionamento**:

1. **Inicialização**
   ```
   ├─ Conecta ao PostgreSQL (pool de conexões)
   ├─ Executa migrations
   ├─ Gera worker_id único (UUID curto)
   └─ Inicia 2 goroutines:
      ├─ processLoop()         → Processa jobs continuamente
      └─ orphanRecoveryLoop()  → Recupera jobs órfãs a cada 30s
   ```

2. **Loop Principal (processLoop)**
   ```go
   for {
       tx := pool.Begin()

       // Busca próxima job disponível
       job := FetchAndLockJob(worker_id)

       if job == nil {
           sleep(1s)  // Fila vazia
           continue
       }

       // Processa
       err := ProcessJob(job)

       if err != nil {
           // Decide retry ou failed
           if retry_count < max_retries {
               MarkJobForRetry()
           } else {
               MarkJobFailed()
           }
       } else {
           MarkJobCompleted()
       }

       tx.Commit()
   }
   ```

3. **SQL de Busca (FetchAndLockJob)**
   ```sql
   UPDATE jobs
   SET status = 'processing',
       updated_at = NOW(),
       locked_at = NOW(),
       locked_by = $1  -- worker_id
   WHERE id = (
       SELECT id FROM jobs
       WHERE status = 'pending'
       ORDER BY id ASC
       FOR UPDATE SKIP LOCKED  ← CHAVE!
       LIMIT 1
   )
   RETURNING *;
   ```

4. **Processamento**
   - Deserializa JSON do payload
   - Simula processamento (10 segundos)
   - Retorna sucesso ou erro

5. **Recuperação de Órfãs (orphanRecoveryLoop)**
   ```sql
   -- A cada 30 segundos
   UPDATE jobs
   SET status = CASE
           WHEN retry_count >= max_retries THEN 'failed'
           ELSE 'pending'
       END,
       locked_at = NULL,
       locked_by = NULL,
       retry_count = retry_count + 1
   WHERE status = 'processing'
     AND locked_at < NOW() - INTERVAL '2 minutes'
   RETURNING *;
   ```

6. **Graceful Shutdown**
   - Recebe SIGINT/SIGTERM
   - Para de buscar novas jobs
   - Aguarda job atual terminar (timeout 65s)
   - Finaliza

### Exemplo de Execução Conjunta

```bash
# Terminal 1 - Publisher
$ cd publish && go run main.go
INFO Publicação concluída total_jobs=10

# Terminal 2 - Consumer 1
$ cd consume && go run main.go
INFO Worker iniciado worker_id=a7f3c291
INFO Processando job worker_id=a7f3c291 job_id=1
INFO Job concluída worker_id=a7f3c291 job_id=1

# Terminal 3 - Consumer 2
$ cd consume && go run main.go
INFO Worker iniciado worker_id=b84d5a02
INFO Processando job worker_id=b84d5a02 job_id=2
INFO Job concluída worker_id=b84d5a02 job_id=2
```

**Resultado**: As 10 jobs são processadas em paralelo por múltiplos workers sem duplicação!

---

## 📊 Estrutura da Tabela

```sql
CREATE TABLE jobs (
    id SERIAL PRIMARY KEY,
    payload JSONB NOT NULL,
    status TEXT DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),

    -- Campos de controle de lock
    locked_at TIMESTAMP,
    locked_by TEXT,

    -- Campos de retry
    retry_count INTEGER DEFAULT 0,
    max_retries INTEGER DEFAULT 3,
    error_message TEXT
);

-- Índice parcial para performance
CREATE INDEX idx_jobs_status_id
ON jobs (status, id)
WHERE status = 'pending';
```

### Estados de uma Job

```
pending ──────► processing ──────► completed
   ▲                 │
   │                 ├──────────► failed (retry_count >= max_retries)
   │                 │
   └─────────────────┘ (retry)
```

---

## 🤔 Por que PostgreSQL como Queue?

### Vantagens vs RabbitMQ/Kafka

| Aspecto               | PostgreSQL Queue        | RabbitMQ/Kafka          |
|-----------------------|-------------------------|-------------------------|
| **Infraestrutura**    | ✅ Reutiliza DB existente | ❌ Requer serviço extra |
| **Transacionalidade** | ✅ Nativa (ACID)        | ⚠️ Complexo             |
| **Debugging**         | ✅ SQL direto           | ❌ Ferramentas específicas |
| **Throughput**        | ⚠️ Centenas/s           | ✅ Milhares/s           |
| **Complexidade**      | ✅ Baixa                | ❌ Alta                 |
| **Escalabilidade**    | ⚠️ Vertical             | ✅ Horizontal           |

### Quando usar PostgreSQL como Queue?

✅ **Use quando:**
- Precisa de garantias transacionais (job + dados no mesmo commit)
- Volume de jobs é moderado (< 1000/s)
- Quer simplicidade operacional
- Já tem PostgreSQL rodando
- Precisa consultar histórico de jobs facilmente

❌ **Não use quando:**
- Precisa de throughput altíssimo (> 10k msgs/s)
- Requer roteamento complexo (topics, exchanges)
- Precisa de filas distribuídas geograficamente

---

## 📦 Instalação e Uso

Veja o arquivo [USAGE.md](USAGE.md) para instruções detalhadas de:
- Setup inicial
- Como executar publisher e consumers
- Testes e exemplos práticos
- Troubleshooting

### Quick Start

```bash
# 1. Iniciar PostgreSQL
docker-compose up -d

# 2. Publicar 10 jobs
cd publish && go run main.go

# 3. Processar com 3 workers
cd consume && go run main.go  # Terminal 1
cd consume && go run main.go  # Terminal 2
cd consume && go run main.go  # Terminal 3
```

---

## 🛠 Tecnologias

- **Go 1.21+** - Linguagem de programação
- **PostgreSQL 18** - Banco de dados
- **pgx/v5** - Driver PostgreSQL (pool, transações)
- **SQLC** - Type-safe SQL code generation
- **golang-migrate** - Database migrations
- **log/slog** - Structured logging

---

## 📚 Recursos Adicionais

- [Documentação SQLC](https://docs.sqlc.dev/)
- [pgx Documentation](https://pkg.go.dev/github.com/jackc/pgx/v5)
- [PostgreSQL Row Locking](https://www.postgresql.org/docs/current/explicit-locking.html)
- [SKIP LOCKED in PostgreSQL](https://www.2ndquadrant.com/en/blog/what-is-select-skip-locked-for-in-postgresql-9-5/)

---

## 📄 Licença

MIT License - veja [USAGE.md](USAGE.md) para detalhes de uso.
