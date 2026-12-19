package config

import "testing"

func TestPipelineConfiguration(t *testing.T) {
	t.Setenv("APP_ENV", "test")
	t.Setenv("DATABASE_URL", "postgres://u:p@db/test")
	t.Setenv("RABBITMQ_URL", "amqp://u:p@broker/")
	t.Setenv("ADMIN_TOKEN", "")
	t.Setenv("ENCRYPTION_KEY", "")
	t.Setenv("HTTP_ADDR", "")
	p, err := LoadPipeline("outbox-publisher")
	if err != nil {
		t.Fatal(err)
	}
	if p.Base.Addr != ":8081" {
		t.Fatal("invalid default address")
	}
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("missing encryption key accepted")
	}
	t.Setenv("ENCRYPTION_KEY", "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=")
	if _, err := LoadPipeline("worker"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WORKER_LEASE", "11s")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("unsafe lease accepted")
	}
	t.Setenv("WORKER_LEASE", "45s")
	t.Setenv("PUBLISH_TIMEOUT", "11s")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("unbounded publish timeout accepted")
	}
	t.Setenv("PUBLISH_TIMEOUT", "5s")
	t.Setenv("RETRY_INITIAL_INTERVAL", "2h")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("unbounded initial retry interval accepted")
	}
	t.Setenv("RETRY_INITIAL_INTERVAL", "5s")
	t.Setenv("RETRY_MAX_INTERVAL", "1s")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("inverted retry intervals accepted")
	}
	t.Setenv("RETRY_MAX_INTERVAL", "1h")
	t.Setenv("RETRY_MULTIPLIER", "1")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("non-exponential multiplier accepted")
	}
	t.Setenv("RETRY_MULTIPLIER", "2")
	t.Setenv("WORKER_CONCURRENCY", "0")
	if _, err := LoadPipeline("worker"); err == nil {
		t.Fatal("invalid concurrency accepted")
	}
}
