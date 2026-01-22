# Guia de Uso - Worker Queue com PostgreSQL

Sistema de worker queue implementado com PostgreSQL usando `FOR UPDATE SKIP LOCKED` para processamento concorrente de jobs.

## Estrutura do Projeto

```
QM-PostgreSQL-Queue/
├── publish/          # Programa publicador de jobs
├── consume/          # Programa consumidor de jobs
├── docker-compose.yaml
├── README.md         # Documentação técnica
└── USAGE.md          # Este arquivo
```

## Pré-requisitos

- Docker e Docker Compose
- Go 1.21+
- SQLC instalado (`go install github.com/sqlc-dev/sqlc/cmd/sqlc@latest`)

## Setup Inicial

### 1. Iniciar PostgreSQL

```bash
docker-compose up -d
```

Aguarde alguns segundos para o PostgreSQL inicializar completamente.

### 2. Verificar se PostgreSQL está rodando

```bash
docker ps | grep postgresql_queue
```

Você deve ver o container `postgresql_queue` em status "Up".

## Usando o Publisher

O programa publisher publica 10 jobs na fila cada vez que é executado.

### Executar Publisher

```bash
cd publish
go run main.go
```

### Output Esperado

```
time=... level=INFO msg="Iniciando publicador de jobs"
time=... level=INFO msg="Executando migrations do banco de dados"
time=... level=INFO msg="Migrations executadas com sucesso"
time=... level=INFO msg="Conexão com banco de dados estabelecida"
time=... level=INFO msg="Iniciando publicação de jobs"
time=... level=INFO msg="Job publicada com sucesso" job_id=1 sequence=1 payload_id=...
...
time=... level=INFO msg="Publicação concluída" total_jobs=10
```

## Usando o Consumer

O programa consumer processa jobs da fila, uma por vez, simulando um processamento de 30 segundos.

### Executar Consumer (1 instância)

```bash
cd consume
go run main.go
```

### Output Esperado

```
time=... level=INFO msg="Worker iniciado" worker_id=079d112a
time=... level=INFO msg="Executando migrations do banco de dados"
time=... level=INFO msg="Migrations já estão atualizadas"
time=... level=INFO msg="Conexão com banco de dados estabelecida" worker_id=079d112a
time=... level=INFO msg="Processando job" worker_id=079d112a job_id=1 payload_id=... message="Job 1 de 10"
time=... level=INFO msg="Job concluída com sucesso" worker_id=079d112a job_id=1 payload_id=... duration_seconds=30.001
time=... level=INFO msg="Processando job" worker_id=079d112a job_id=2 payload_id=... message="Job 2 de 10"
...
```

### Executar Múltiplos Consumers

Para testar o processamento paralelo, abra múltiplos terminais e execute o consumer em cada um:

**Terminal 1:**
```bash
cd consume && go run main.go
```

**Terminal 2:**
```bash
cd consume && go run main.go
```

**Terminal 3:**
```bash
cd consume && go run main.go
```

Cada worker terá um `worker_id` único e processará jobs diferentes!

### Parar Consumer

Pressione `Ctrl+C` para graceful shutdown.

## Verificando Jobs no Banco

### Ver todas as jobs

```bash
docker exec postgresql_queue psql -U postgres -c "SELECT id, status, payload->>'message' as message FROM jobs ORDER BY id;"
```

### Ver contagem por status

```bash
docker exec postgresql_queue psql -U postgres -c "SELECT status, COUNT(*) FROM jobs GROUP BY status;"
```

### Ver jobs com timestamps

```bash
docker exec postgresql_queue psql -U postgres -c "SELECT id, status, created_at, updated_at FROM jobs ORDER BY id DESC LIMIT 20;"
```

### Limpar todas as jobs

```bash
docker exec postgresql_queue psql -U postgres -c "TRUNCATE TABLE jobs;"
```

## Testes Recomendados

### Teste 1: Publisher + Consumer Único

1. Limpar banco:
   ```bash
   docker exec postgresql_queue psql -U postgres -c "TRUNCATE TABLE jobs;"
   ```

2. Publicar 10 jobs:
   ```bash
   cd publish && go run main.go
   ```

3. Executar 1 consumer e observar:
   ```bash
   cd consume && go run main.go
   ```

4. Resultado esperado: 10 jobs processadas sequencialmente em ~5 minutos (10 × 30s)

### Teste 2: Múltiplos Consumers

1. Limpar banco:
   ```bash
   docker exec postgresql_queue psql -U postgres -c "TRUNCATE TABLE jobs;"
   ```

2. Abrir 3 terminais e executar consumer em cada um

3. Em um 4º terminal, publicar jobs:
   ```bash
   cd publish && go run main.go
   ```

4. Observar nos logs que cada worker processa jobs diferentes

5. Resultado esperado: 10 jobs processadas em ~2 minutos (com 3 workers paralelos)

### Teste 3: Stress Test

1. Limpar banco

2. Modificar temporariamente [publish/main.go:58](publish/main.go#L58) para publicar 100 jobs:
   ```go
   for i := 1; i <= 100; i++ {
   ```

3. Publicar jobs:
   ```bash
   cd publish && go run main.go
   ```

4. Executar 5 consumers simultâneos

5. Verificar que todas as 100 jobs são processadas sem duplicação:
   ```bash
   docker exec postgresql_queue psql -U postgres -c "SELECT status, COUNT(*) FROM jobs GROUP BY status;"
   ```

## Configuração do Banco de Dados

- **Host:** 127.0.0.1
- **Porta:** 5432
- **Usuário:** postgres
- **Senha:** postgres
- **Database:** postgres

Configurado em:
- [publish/main.go:14](publish/main.go#L14)
- [consume/main.go:21](consume/main.go#L21)

## Tecnologias Utilizadas

- **Go 1.21+** - Linguagem
- **PostgreSQL 18** - Banco de dados
- **pgx/v5** - Driver PostgreSQL
- **SQLC** - Gerador de código type-safe
- **golang-migrate** - Migrations
- **log/slog** - Logging estruturado

## Troubleshooting

### Erro: "connection refused"

Certifique-se que o PostgreSQL está rodando:
```bash
docker ps | grep postgresql_queue
```

Se não estiver, inicie:
```bash
docker-compose up -d
sleep 5
```

### Erro: "port 5432 already allocated"

Há outro PostgreSQL rodando. Pare-o:
```bash
docker ps | grep postgres
docker stop <container_id>
docker-compose up -d
```

### Jobs ficam em "processing"

Se um consumer for interrompido abruptamente, jobs podem ficar travadas em "processing". Para resetar:
```bash
docker exec postgresql_queue psql -U postgres -c "UPDATE jobs SET status = 'pending' WHERE status = 'processing';"
```

## Arquitetura

### Como Funciona o `FOR UPDATE SKIP LOCKED`

1. Consumer executa query: `SELECT ... FOR UPDATE SKIP LOCKED`
2. PostgreSQL trava a linha (lock) para este consumer
3. Outros consumers ignoram (skip) linhas travadas
4. Consumer atualiza status para 'processing' e retorna a job
5. Consumer processa a job
6. Consumer marca como 'completed'
7. Lock é liberado

### Status das Jobs

- **pending** - Job criada, aguardando processamento
- **processing** - Job sendo processada por um worker
- **completed** - Job processada com sucesso
- **failed** - Job falhou (erro na deserialização ou processamento)

## Performance

- **Índice otimizado:** `idx_jobs_status_id` acelera queries de jobs pendentes
- **Polling interval:** 1 segundo quando fila vazia (ajustável)
- **Throughput:** ~2 jobs/minuto por worker (com sleep de 30s)
- **Concorrência:** Ilimitada (limitada apenas por recursos do PostgreSQL)

## Próximos Passos

Possíveis melhorias:

1. ✅ Sistema básico implementado
2. 🔲 Retry automático para jobs falhadas
3. 🔲 Dead letter queue (DLQ)
4. 🔲 Priorização de jobs
5. 🔲 Timeout configurável por job
6. 🔲 Métricas e monitoramento
7. 🔲 Dashboard web para visualização
8. 🔲 API REST para gerenciamento
