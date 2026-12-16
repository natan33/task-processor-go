// Package queue abstrai a fila Redis: enqueue idempotente, dequeue, retry e DLQ.
package queue

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/natan33/go-batch-processor/internal/jobs"
	"github.com/redis/go-redis/v9"
)

const (
	ChaveFila = "jobs:fila"
	ChaveDLQ  = "jobs:dlq"
	prefixoIdempotencia = "jobs:idempotencia:"
	ttlIdempotencia     = 24 * time.Hour
)

type Fila struct {
	rdb *redis.Client
}

func Nova(addr string) *Fila {
	return &Fila{rdb: redis.NewClient(&redis.Options{Addr: addr})}
}

func (f *Fila) Ping(ctx context.Context) error { return f.rdb.Ping(ctx).Err() }

// Enfileirar grava o job uma única vez por IdempotencyKey.
// Retorna (true, nil) se enfileirou; (false, nil) se já existia (duplicado).
func (f *Fila) Enfileirar(ctx context.Context, j *jobs.Job) (bool, error) {
	if err := j.Validar(); err != nil {
		return false, err
	}
	novo, err := f.rdb.SetNX(ctx, prefixoIdempotencia+j.IdempotencyKey, j.ID, ttlIdempotencia).Result()
	if err != nil {
		return false, fmt.Errorf("idempotência: %w", err)
	}
	if !novo {
		return false, nil
	}
	dados, err := json.Marshal(j)
	if err != nil {
		return false, err
	}
	if err := f.rdb.RPush(ctx, ChaveFila, dados).Err(); err != nil {
		return false, fmt.Errorf("enfileirar: %w", err)
	}
	return true, nil
}

// Desenfileirar bloqueia até haver job ou o contexto expirar.
func (f *Fila) Desenfileirar(ctx context.Context, timeout time.Duration) (*jobs.Job, error) {
	res, err := f.rdb.BLPop(ctx, timeout, ChaveFila).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var j jobs.Job
	if err := json.Unmarshal([]byte(res[1]), &j); err != nil {
		return nil, fmt.Errorf("job corrompido: %w", err)
	}
	return &j, nil
}

// Reenfileirar devolve o job à fila para nova tentativa (sem checar idempotência).
func (f *Fila) Reenfileirar(ctx context.Context, j *jobs.Job) error {
	dados, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return f.rdb.RPush(ctx, ChaveFila, dados).Err()
}

// MoverParaDLQ guarda o job que esgotou as tentativas para inspeção manual.
func (f *Fila) MoverParaDLQ(ctx context.Context, j *jobs.Job) error {
	j.Status = jobs.StatusFalhou
	dados, err := json.Marshal(j)
	if err != nil {
		return err
	}
	return f.rdb.RPush(ctx, ChaveDLQ, dados).Err()
}
