// Package jobs define o modelo de job e as regras puras de retry/idempotência.
package jobs

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

type Status string

const (
	StatusPendente  Status = "pendente"
	StatusExecutando Status = "executando"
	StatusConcluido Status = "concluido"
	StatusFalhou    Status = "falhou"
)

// Job é uma unidade de trabalho em lote (dados fictícios no M1).
type Job struct {
	ID             string            `json:"id"`
	Tipo           string            `json:"tipo"`
	Payload        map[string]string `json:"payload"`
	IdempotencyKey string            `json:"idempotency_key"`
	Tentativas     int               `json:"tentativas"`
	Status         Status            `json:"status"`
	CriadoEm       time.Time         `json:"criado_em"`
}

var TiposValidos = map[string]bool{"relatorio": true, "exportacao": true, "notificacao": true}

func (j *Job) Validar() error {
	if strings.TrimSpace(j.ID) == "" {
		return errors.New("id obrigatório")
	}
	if !TiposValidos[j.Tipo] {
		return fmt.Errorf("tipo inválido: %q", j.Tipo)
	}
	if strings.TrimSpace(j.IdempotencyKey) == "" {
		return errors.New("idempotency_key obrigatória")
	}
	return nil
}

// Backoff exponencial com teto: 1s, 2s, 4s... até 30s.
func Backoff(tentativa int) time.Duration {
	if tentativa < 1 {
		tentativa = 1
	}
	d := time.Second << (tentativa - 1)
	if d > 30*time.Second {
		return 30 * time.Second
	}
	return d
}

// DeveIrParaDLQ decide se o job esgotou as tentativas.
func DeveIrParaDLQ(tentativas, maxTentativas int) bool {
	return tentativas >= maxTentativas
}
