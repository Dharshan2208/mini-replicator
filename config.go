package main

import (
	"os"
	"time"
)

type Config struct {
	SourceDSN       string
	DestDSN         string
	Schema          string
	Table           string
	LoadInterval    time.Duration
	PublicationName string
	SlotName        string
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func loadConfig() Config {
	return Config{
		SourceDSN: envOrDefault("SOURCE_DSN",
			"postgres://user:password@localhost:5433/postgres?sslmode=disable"),
		DestDSN: envOrDefault("DEST_DSN",
			"postgres://user:password@localhost:5434/postgres?sslmode=disable"),
		Schema:          envOrDefault("TARGET_SCHEMA", "public"),
		Table:           envOrDefault("TARGET_TABLE", "users"),
		LoadInterval:    20 * time.Millisecond,
		PublicationName: envOrDefault("PUBLICATION_NAME", "mini_pub"),
		SlotName:        envOrDefault("SLOT_NAME", "mini_slot"),
	}
}
