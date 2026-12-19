package config

import (
	"errors"
	"os"
	"strconv"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
)

type Pipeline struct {
	Base                                     Config
	Exchange, Queue, RoutingKey              string
	Concurrency                              int
	HTTPTimeout, Lease, PublishTimeout, Poll time.Duration
	ResponseLimit                            int64
	Retry                                    domain.RetryPolicy
}

func LoadPipeline(role string) (Pipeline, error) {
	var p Pipeline
	if role != "worker" && role != "outbox-publisher" {
		return p, errors.New("invalid process role")
	}
	var err error
	p.Base, err = load(false, role == "worker")
	if err != nil {
		return p, err
	}
	if os.Getenv("HTTP_ADDR") == "" {
		if role == "worker" {
			p.Base.Addr = ":8082"
		} else {
			p.Base.Addr = ":8081"
		}
	}
	p.Exchange = env("RABBITMQ_EXCHANGE", "webhook.deliveries")
	p.Queue = env("RABBITMQ_QUEUE", "webhook.deliveries")
	p.RoutingKey = env("RABBITMQ_ROUTING_KEY", "delivery")
	for _, s := range []string{p.Exchange, p.Queue, p.RoutingKey} {
		if len(s) > 200 {
			return p, errors.New("AMQP topology name too long")
		}
	}
	p.Concurrency, err = integer("WORKER_CONCURRENCY", 4, 1, 128)
	if err != nil {
		return p, err
	}
	p.Retry = domain.DefaultRetryPolicy()
	p.Retry.MaxAttempts, err = integer("WORKER_MAX_ATTEMPTS", 8, 1, 100)
	if err != nil {
		return p, err
	}
	p.Retry.Initial, err = duration("RETRY_INITIAL_INTERVAL", 5*time.Second)
	if err != nil {
		return p, err
	}
	p.Retry.Max, err = durationLimit("RETRY_MAX_INTERVAL", time.Hour, time.Hour)
	if err != nil {
		return p, err
	}
	p.Retry.Multiplier, err = integer("RETRY_MULTIPLIER", 2, 2, 10)
	if err != nil {
		return p, err
	}
	if !p.Retry.Valid() {
		return p, errors.New("invalid retry policy: initial interval must not exceed maximum")
	}
	n, err := integer("HTTP_RESPONSE_LIMIT", 4096, 0, 65536)
	if err != nil {
		return p, err
	}
	p.ResponseLimit = int64(n)
	p.HTTPTimeout, err = duration("DELIVERY_HTTP_TIMEOUT", 10*time.Second)
	if err != nil {
		return p, err
	}
	p.Lease, err = duration("WORKER_LEASE", 45*time.Second)
	if err != nil {
		return p, err
	}
	if p.Lease < p.HTTPTimeout+10*time.Second {
		return p, errors.New("WORKER_LEASE must exceed DELIVERY_HTTP_TIMEOUT by at least 10s")
	}
	p.PublishTimeout, err = duration("PUBLISH_TIMEOUT", 5*time.Second)
	if err != nil {
		return p, err
	}
	if p.PublishTimeout > 10*time.Second {
		return p, errors.New("PUBLISH_TIMEOUT cannot exceed 10s")
	}
	p.Poll, err = duration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond)
	return p, err
}
func env(name, fallback string) string {
	if s := os.Getenv(name); s != "" {
		return s
	}
	return fallback
}
func integer(name string, fallback, min, max int) (int, error) {
	s := os.Getenv(name)
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < min || n > max {
		return 0, errors.New("invalid " + name)
	}
	return n, nil
}
func duration(name string, fallback time.Duration) (time.Duration, error) {
	return durationLimit(name, fallback, 5*time.Minute)
}
func durationLimit(name string, fallback, limit time.Duration) (time.Duration, error) {
	s := os.Getenv(name)
	if s == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d < 10*time.Millisecond || d > limit {
		return 0, errors.New("invalid " + name)
	}
	return d, nil
}
