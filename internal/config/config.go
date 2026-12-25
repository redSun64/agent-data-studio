package config

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	Addr                 string
	DataDir              string
	DBPath               string
	DuckDBPath           string
	WebDir               string
	AdminToken           string
	MaxUploadMB          int64
	MaxConcurrentRuns    int
	RunLogRetention      int
	DagsterGraphQLURL    string
	DagsterLocationName  string
	DagsterInternalToken string
	EnableTestFaults     bool
	Version              string
	BuildCommit          string
}

func Load() Config {
	dataDir := env("ADS_DATA_DIR", "./data")
	abs, err := filepath.Abs(dataDir)
	if err == nil {
		dataDir = abs
	}
	maxMB, _ := strconv.ParseInt(env("ADS_MAX_UPLOAD_MB", "20"), 10, 64)
	if maxMB <= 0 {
		maxMB = 20
	}
	maxRuns, _ := strconv.Atoi(env("ADS_MAX_CONCURRENT_RUNS", "2"))
	if maxRuns <= 0 {
		maxRuns = 2
	}
	retention, _ := strconv.Atoi(env("ADS_RUN_HISTORY_LIMIT", "500"))
	if retention <= 0 {
		retention = 500
	}
	return Config{
		Addr:              env("ADS_ADDR", ":8080"),
		DataDir:           dataDir,
		DBPath:            env("ADS_DB_PATH", filepath.Join(dataDir, "ads.db")),
		DuckDBPath:        env("ADS_DUCKDB_PATH", filepath.Join(dataDir, "warehouse.duckdb")),
		WebDir:            env("ADS_WEB_DIR", ""),
		AdminToken:        os.Getenv("ADS_ADMIN_TOKEN"),
		MaxUploadMB:       maxMB,
		MaxConcurrentRuns:    maxRuns,
		RunLogRetention:      retention,
		DagsterGraphQLURL:    env("ADS_DAGSTER_GRAPHQL_URL", ""),
		DagsterLocationName:  env("ADS_DAGSTER_LOCATION_NAME", "ads_orchestrator"),
		DagsterInternalToken: os.Getenv("ADS_DAGSTER_INTERNAL_TOKEN"),
		EnableTestFaults:     os.Getenv("ADS_ENABLE_TEST_FAULTS") == "1",
		Version:              env("ADS_VERSION", "0.1.0"),
		BuildCommit:          env("ADS_BUILD_COMMIT", "dev"),
	}
}

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}
