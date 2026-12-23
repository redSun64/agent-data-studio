package main

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/redSun64/agent-data-studio/internal/api"
	"github.com/redSun64/agent-data-studio/internal/config"
	"github.com/redSun64/agent-data-studio/internal/engine"
	"github.com/redSun64/agent-data-studio/internal/store"
	webembed "github.com/redSun64/agent-data-studio/web"
)

var (
	buildVersion = ""
	buildCommit  = ""
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := config.Load()
	if buildVersion != "" && cfg.Version == "0.1.0" {
		cfg.Version = buildVersion
	}
	if buildCommit != "" && cfg.BuildCommit == "dev" {
		cfg.BuildCommit = buildCommit
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		logger.Error("create data dir", "err", err)
		os.Exit(1)
	}
	if err := os.MkdirAll(filepath.Join(cfg.DataDir, "workspaces"), 0o755); err != nil {
		logger.Error("create workspace dir", "err", err)
		os.Exit(1)
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil {
		logger.Error("open sqlite", "err", err)
		os.Exit(1)
	}
	defer st.Close()
	eng := engine.New(cfg.DataDir)

	var webFS fs.FS
	if cfg.WebDir != "" {
		webFS = os.DirFS(cfg.WebDir)
		logger.Info("serving web from directory", "dir", cfg.WebDir)
	} else if webembed.Embedded {
		sub, err := fs.Sub(webembed.Dist, "dist")
		if err != nil {
			logger.Error("embedded web fs", "err", err)
			os.Exit(1)
		}
		webFS = sub
		logger.Info("serving embedded web bundle")
	} else {
		logger.Warn("web bundle not embedded in this build; API only (build with -tags embedweb or set ADS_WEB_DIR)")
	}

	srv := api.NewServer(cfg, st, eng, webFS)
	defer srv.Close()
	httpServer := &http.Server{
		Addr:              cfg.Addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 15 * time.Second,
		ReadTimeout:       5 * time.Minute,
		WriteTimeout:      5 * time.Minute,
		IdleTimeout:       120 * time.Second,
	}
	logger.Info("agent-data-studio starting", "addr", cfg.Addr, "dataDir", cfg.DataDir, "version", cfg.Version, "commit", cfg.BuildCommit, "localOpenMode", cfg.AdminToken == "")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdownCtx)
	}()
	if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("listen", "err", err)
		os.Exit(1)
	}
	logger.Info("shutdown complete")
}
