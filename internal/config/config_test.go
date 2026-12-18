package config

import (
	"encoding/base64"
	"testing"
)

func TestLoad(t *testing.T) {
	t.Setenv("ENCRYPTION_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	t.Setenv("ADMIN_TOKEN", "12345678901234567890123456789012")
	t.Setenv("DATABASE_URL", "postgres://u:p@localhost/db?sslmode=disable")
	t.Setenv("RABBITMQ_URL", "amqp://u:p@localhost/")
	t.Setenv("APP_ENV", "development")
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("APP_ENV", "production")
	if _, err := Load(); err == nil {
		t.Fatal("insecure production accepted")
	}
	t.Setenv("DATABASE_URL", "postgres://u:p@db/db?sslmode=verify-full")
	t.Setenv("RABBITMQ_URL", "amqps://u:p@broker/")
	if _, err := Load(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ENCRYPTION_KEY", "bad")
	if _, err := Load(); err == nil {
		t.Fatal("invalid key accepted")
	}
}
