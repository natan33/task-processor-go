// Package worker consome a fila e processa jobs com retry e DLQ.
package worker

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/natan33/go-batch-processor/internal/jobs"
	"github.com/natan33/go-batch-processor/internal/queue"
)

// Processador executa um job. No M1 é fictício; em produção seria o trabalho real.
type Processador func(ctx context.Context, j *jobs.Job) error

type Worker struct {
	Fila          *queue.Fila
	Processar     Processador
	MaxTentativas int
	Log           *slog.Logger
	// Dormir é injetável para testes não esperarem o backoff real.
	Dormir func(time.Duration)
}

func (w *Worker) logger() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

// ProcessarUm pega um job da fila e processa. Retorna false se a fila estava vazia.
func (w *Worker) ProcessarUm(ctx context.Context) (bool, error) {
	j, err := w.Fila.Desenfileirar(ctx, 2*time.Second)
	if err != nil || j == nil {
		return false, err
	}
	j.Tentativas++
	j.Status = jobs.StatusExecutando
	log := w.logger().With("job_id", j.ID, "tipo", j.Tipo, "tentativa", j.Tentativas)

	if err := w.Processar(ctx, j); err != nil {
		log.Warn("job falhou", "erro", err.Error())
		if jobs.DeveIrParaDLQ(j.Tentativas, w.MaxTentativas) {
			log.Error("job esgotou tentativas, movendo para DLQ")
			return true, w.Fila.MoverParaDLQ(ctx, j)
		}
		espera := jobs.Backoff(j.Tentativas)
		log.Info("reenfileirando com backoff", "espera", espera.String())
		if w.Dormir != nil {
			w.Dormir(espera)
		} else {
			time.Sleep(espera)
		}
		j.Status = jobs.StatusPendente
		return true, w.Fila.Reenfileirar(ctx, j)
	}
	j.Status = jobs.StatusConcluido
	log.Info("job concluído")
	return true, nil
}

// Rodar consome a fila até o contexto ser cancelado.
func (w *Worker) Rodar(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if _, err := w.ProcessarUm(ctx); err != nil {
			w.logger().Error("erro no ciclo do worker", "erro", fmt.Sprint(err))
			time.Sleep(time.Second)
		}
	}
}
