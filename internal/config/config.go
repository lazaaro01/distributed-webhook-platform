package config

import (
	"encoding/base64"
	"errors"
	"net/url"
	"os"
)

type Config struct {
	Addr, DatabaseURL, RabbitURL, AdminToken, Environment string
	EncryptionKey                                         []byte
}

func Load() (Config, error) {
	return load(true, true)
}
func load(admin, key bool) (Config, error) {
	c := Config{Addr: os.Getenv("HTTP_ADDR"), DatabaseURL: os.Getenv("DATABASE_URL"), RabbitURL: os.Getenv("RABBITMQ_URL"), AdminToken: os.Getenv("ADMIN_TOKEN"), Environment: os.Getenv("APP_ENV")}
	if c.Addr == "" {
		c.Addr = ":8080"
	}
	if c.Environment == "" {
		c.Environment = "development"
	}
	if c.Environment != "development" && c.Environment != "production" && c.Environment != "test" {
		return c, errors.New("invalid APP_ENV")
	}
	var err error
	c.EncryptionKey, err = base64.StdEncoding.DecodeString(os.Getenv("ENCRYPTION_KEY"))
	if key && (err != nil || len(c.EncryptionKey) != 32) {
		return c, errors.New("ENCRYPTION_KEY must be base64 of 32 bytes")
	}
	if admin && len(c.AdminToken) < 32 {
		return c, errors.New("ADMIN_TOKEN must have at least 32 characters")
	}
	u, err := url.Parse(c.DatabaseURL)
	if err != nil || u.Host == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		return c, errors.New("invalid DATABASE_URL")
	}
	if c.Environment == "production" && u.Query().Get("sslmode") != "verify-full" {
		return c, errors.New("production database requires sslmode=verify-full")
	}
	u, err = url.Parse(c.RabbitURL)
	if err != nil || u.Host == "" || (u.Scheme != "amqp" && u.Scheme != "amqps") {
		return c, errors.New("invalid RABBITMQ_URL")
	}
	if c.Environment == "production" && u.Scheme != "amqps" {
		return c, errors.New("production broker requires amqps")
	}
	return c, nil
}
