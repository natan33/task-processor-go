package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/natan33/go-batch-processor/internal/jobs"
	"github.com/natan33/go-batch-processor/internal/queue"
)

func novoWorker(t *testing.T, processar Processador) (*Worker, *queue.Fila) {
	t.Helper()
	mr := miniredis.RunT(t)
	fila := queue.Nova(mr.Addr())
	return &Worker{Fila: fila, Processar: processar, MaxTentativas: 3, Dormir: func(time.Duration) {}}, fila
}

func enfileirar(t *testing.T, fila *queue.Fila, chave string) {
	t.Helper()
	j := &jobs.Job{ID: "j1", Tipo: "relatorio", IdempotencyKey: chave, Status: jobs.StatusPendente}
	novo, err := fila.Enfileirar(context.Background(), j)
	if err != nil || !novo {
		t.Fatalf("enqueue: novo=%v err=%v", novo, err)
	}
}

func TestIdempotencia(t *testing.T) {
	_, fila := novoWorker(t, func(context.Context, *jobs.Job) error { return nil })
	enfileirar(t, fila, "mesma-chave")
	j := &jobs.Job{ID: "j2", Tipo: "relatorio", IdempotencyKey: "mesma-chave"}
	novo, err := fila.Enfileirar(context.Background(), j)
	if err != nil || novo {
		t.Fatalf("duplicado deveria ser recusado: novo=%v err=%v", novo, err)
	}
}

func TestProcessaComSucesso(t *testing.T) {
	w, fila := novoWorker(t, func(context.Context, *jobs.Job) error { return nil })
	enfileirar(t, fila, "k-ok")
	fez, err := w.ProcessarUm(context.Background())
	if !fez || err != nil {
		t.Fatalf("fez=%v err=%v", fez, err)
	}
}

func TestRetryAteDLQ(t *testing.T) {
	w, fila := novoWorker(t, func(context.Context, *jobs.Job) error { return errors.New("boom") })
	enfileirar(t, fila, "k-falha")
	for i := 0; i < 3; i++ {
		if _, err := w.ProcessarUm(context.Background()); err != nil {
			t.Fatalf("ciclo %d: %v", i, err)
		}
	}
	// Depois de 3 tentativas o job está na DLQ e a fila principal está vazia.
	fez, err := w.ProcessarUm(context.Background())
	if fez || err != nil {
		t.Fatalf("fila deveria estar vazia: fez=%v err=%v", fez, err)
	}
}
