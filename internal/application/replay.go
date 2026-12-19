package application

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/local/distributed-webhook-platform/internal/domain"
)

func (s *Service) Replay(ctx context.Context, org, id, key string) (domain.Replay, error) {
	if len(key) > 200 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) || (key != "" && strings.TrimSpace(key) == "") {
		return domain.Replay{}, invalid("Idempotency-Key must contain 1..200 bytes when provided")
	}
	return s.Repo.Replay(ctx, org, id, key)
}
