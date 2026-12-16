// Worker que consome a fila Redis e processa os jobs.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/natan33/go-batch-processor/internal/jobs"
	"github.com/natan33/go-batch-processor/internal/queue"
	"github.com/natan33/go-batch-processor/internal/worker"
)

func env(chave, padrao string) string {
	if v := os.Getenv(chave); v != "" {
		return v
	}
	return padrao
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	maxTentativas, _ := strconv.Atoi(env("MAX_TENTATIVAS", "3"))

	// Processador fictício do M1: simula trabalho e falha se payload pedir.
	processar := func(ctx context.Context, j *jobs.Job) error {
		time.Sleep(100 * time.Millisecond)
		if j.Payload["simular_falha"] == "true" {
			return fmt.Errorf("falha simulada do job %s", j.ID)
		}
		return nil
	}

	w := &worker.Worker{
		Fila:          queue.Nova(env("REDIS_ADDR", "localhost:6379")),
		Processar:     processar,
		MaxTentativas: maxTentativas,
		Log:           log,
	}
	ctx, parar := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer parar()
	log.Info("worker iniciado", "max_tentativas", maxTentativas)
	if err := w.Rodar(ctx); err != nil && ctx.Err() == nil {
		log.Error("worker encerrou com erro", "erro", err.Error())
		os.Exit(1)
	}
	log.Info("worker encerrado")
}
