# go-batch-processor

Processador em lote em **Go** com filas **Redis** e **Docker**.

## Em palavras simples

Imagine uma fila de tarefas: você entrega um pedido (um "job"), ele entra numa
fila e um funcionário (o "worker") pega um por um e executa. Se der erro, ele
tenta de novo algumas vezes, esperando um pouco mais a cada tentativa. Se
continuar falhando, o pedido vai para uma caixa separada (a DLQ) para alguém
olhar depois, em vez de travar a fila inteira. E se o mesmo pedido for enviado
duas vezes por engano, ele só é executado uma vez (idempotência).

## Problema

Trabalhos em lote (gerar relatórios, exportar arquivos, enviar notificações)
não devem travar a API nem se perder quando algo falha. Este projeto mostra o
padrão clássico de fila com garantias mínimas de produção: idempotência,
retry com backoff exponencial, DLQ e logs estruturados.

## Arquitetura

```
POST /jobs ──> API (cmd/api) ──> Redis (fila jobs:fila) ──> Worker (cmd/worker)
                                      │                            │
                                      │ idempotência (SETNX)       ├─ sucesso → concluído
                                      └─ DLQ (jobs:dlq) <──────────┤─ falha → retry com backoff
                                                                   └─ esgotou → DLQ
```

- `internal/jobs` — modelo do job, validação, backoff e regra de DLQ (regras puras, testáveis).
- `internal/queue` — fila Redis: enqueue idempotente, dequeue bloqueante, requeue e DLQ.
- `internal/worker` — consome a fila, processa com retry/DLQ e logs JSON (`log/slog`).
- `cmd/api` — API HTTP (`POST /jobs`, `GET /health`).
- `cmd/worker` — processo worker com shutdown gracioso (SIGINT/SIGTERM).

Tipos de job aceitos (allowlist): `relatorio`, `exportacao`, `notificacao`.
Dados fictícios — nenhum dado real de empresa ou cliente.

## Como rodar

Com Docker:

```bash
docker compose up --build
curl -X POST localhost:8080/jobs -d '{"id":"1","tipo":"relatorio","idempotency_key":"abc-1","payload":{}}'
# repetir o mesmo idempotency_key retorna {"duplicado":true}
# payload {"simular_falha":"true"} força falha para ver retry e DLQ nos logs
```

Sem Docker (precisa de Redis local):

```bash
cp .env.example .env
go run ./cmd/api
go run ./cmd/worker
```

## Testes

```bash
go vet ./...
go test ./...
```

Testes unitários das regras (validação, backoff, DLQ) e do worker com
`miniredis` (idempotência, sucesso e retry até a DLQ), sem precisar de Redis
real. CI no GitHub Actions roda vet + testes a cada push.

## Resultados (M1)

- Enqueue idempotente: mesma `idempotency_key` nunca entra duas vezes (TTL 24h).
- Retry com backoff exponencial (1s, 2s, 4s... teto 30s) até `MAX_TENTATIVAS` (padrão 3).
- Jobs que esgotam tentativas vão para a DLQ (`jobs:dlq`) para inspeção.
- Logs estruturados em JSON com `job_id`, `tipo` e `tentativa`.
- Compose sobe api + worker + redis com healthcheck e usuário não-root.

## Limitações honestas

- Processador do M1 é fictício (simula trabalho/falha); o trabalho real entra no lugar dele.
- Sem autenticação na API e sem persistência de status consultável (só fila e DLQ).
- Idempotência vale por 24h; depois disso a mesma chave pode enfileirar de novo.
- Um worker por processo; escala horizontal é subir mais réplicas do worker.

## Próximos passos

- Endpoint de status do job e listagem da DLQ.
- Métricas (Prometheus) e reprocessamento manual da DLQ.
- Deploy em VPS com o mesmo compose.
