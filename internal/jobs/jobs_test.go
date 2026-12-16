package jobs

import (
	"testing"
	"time"
)

func TestValidar(t *testing.T) {
	ok := &Job{ID: "1", Tipo: "relatorio", IdempotencyKey: "k1"}
	if err := ok.Validar(); err != nil {
		t.Fatalf("job válido rejeitado: %v", err)
	}
	for _, j := range []*Job{
		{Tipo: "relatorio", IdempotencyKey: "k"},
		{ID: "1", Tipo: "invalido", IdempotencyKey: "k"},
		{ID: "1", Tipo: "relatorio"},
	} {
		if err := j.Validar(); err == nil {
			t.Fatalf("job inválido aceito: %+v", j)
		}
	}
}

func TestBackoff(t *testing.T) {
	if Backoff(1) != time.Second || Backoff(2) != 2*time.Second || Backoff(3) != 4*time.Second {
		t.Fatal("backoff exponencial incorreto")
	}
	if Backoff(20) != 30*time.Second {
		t.Fatal("backoff deveria ter teto de 30s")
	}
}

func TestDLQ(t *testing.T) {
	if DeveIrParaDLQ(2, 3) || !DeveIrParaDLQ(3, 3) {
		t.Fatal("decisão de DLQ incorreta")
	}
}
