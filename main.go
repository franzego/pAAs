package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/franzego/paas/internal/api"
	"github.com/franzego/paas/internal/db"
	"github.com/franzego/paas/internal/docker"
	"github.com/franzego/paas/internal/ingress"
	"github.com/franzego/paas/internal/repo"
	"github.com/franzego/paas/internal/services"
	"github.com/franzego/paas/web"
	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
)

func main() {
	dbPath := os.Getenv("PAAS_DB_PATH")
	if dbPath == "" {
		dbPath = "data/paas.db"
	}

	database, err := db.Open(dbPath)
	if err != nil {
		slog.Error("failed to open sqlite db", "path", dbPath, "err", err)
		os.Exit(1)
	}
	defer database.Close()

	dockerRunner, err := docker.NewDockerRunner("")
	if err != nil {
		slog.Error("failed to initialize docker client", "err", err)
		os.Exit(1)
	}
	defer dockerRunner.Close()

	timings := services.DefaultTimings()
	if rawSoak := os.Getenv("PAAS_SOAK_DURATION"); rawSoak != "" {
		if d, parseErr := time.ParseDuration(rawSoak); parseErr == nil && d > 0 {
			timings.SoakDuration = d
		} else {
			slog.Warn("ignoring invalid PAAS_SOAK_DURATION", "value", rawSoak)
		}
	}

	caddyClient := ingress.NewCaddyClient("", timings.DrainFloor)

	store := repo.NewStore(database)
	deployer := services.NewDeployer(store, os.Getenv("PAAS_BASE_DOMAIN")).
		WithDockerRunner(dockerRunner).
		WithIngressRouter(caddyClient).
		WithTimings(timings)
	defer deployer.Shutdown()

	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	r.Use(middleware.Logger)
	r.Use(middleware.Recoverer)

	r.Use(cors.Handler(cors.Options{
		AllowedOrigins: []string{"http://localhost:*"},
		AllowedMethods: []string{"GET", "POST", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{"Accept", "Authorization", "Content-Type", "Last-Event-ID"},
	}))

	h := api.NewHandler(deployer)

	r.Get("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	r.Post("/deploy", h.Deploy)
	r.Get("/deployments/{id}/logs", h.StreamLogs)
	r.Handle("/*", web.Handler())

	addr := ":8080"
	slog.Info("server listening", "addr", addr, "soak_duration", timings.SoakDuration)
	if err := http.ListenAndServe(addr, r); err != nil {
		slog.Error("server failed", "err", err)
		os.Exit(1)
	}
}
