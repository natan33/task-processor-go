// API HTTP que enfileira jobs no Redis.
package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/natan33/go-batch-processor/internal/jobs"
	"github.com/natan33/go-batch-processor/internal/queue"
)

func env(chave, padrao string) string {
	if v := os.Getenv(chave); v != "" {
		return v
	}
	return padrao
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	fila := queue.Nova(env("REDIS_ADDR", "localhost:6379"))
	porta := env("PORT", "8080")

	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		if err := fila.Ping(r.Context()); err != nil {
			http.Error(w, `{"status":"redis indisponível"}`, http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"status":"ok"}`)
	})
	mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
		var j jobs.Job
		if err := json.NewDecoder(r.Body).Decode(&j); err != nil {
			http.Error(w, `{"erro":"json inválido"}`, http.StatusBadRequest)
			return
		}
		if j.CriadoEm.IsZero() {
			j.CriadoEm = time.Now().UTC()
		}
		j.Status = jobs.StatusPendente
		novo, err := fila.Enfileirar(r.Context(), &j)
		if err != nil {
			log.Warn("enqueue recusado", "erro", err.Error())
			http.Error(w, `{"erro":"`+err.Error()+`"}`, http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if !novo {
			w.WriteHeader(http.StatusOK)
			fmt.Fprint(w, `{"duplicado":true,"mensagem":"idempotency_key já enfileirada"}`)
			return
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"id":%q,"status":"pendente"}`, j.ID)
	})

	log.Info("api ouvindo", "porta", porta)
	if err := http.ListenAndServe(":"+porta, mux); err != nil {
		log.Error("api encerrou", "erro", err.Error())
		os.Exit(1)
	}
}
