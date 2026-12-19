package application

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/local/distributed-webhook-platform/internal/domain"
	"github.com/local/distributed-webhook-platform/internal/security"
)

type DeliveryStore interface {
	Claim(context.Context, string, time.Duration, domain.RetryPolicy) (domain.DeliveryTask, bool, error)
	Finish(context.Context, domain.DeliveryTask, domain.DeliveryOutcome) error
}
type Sender interface {
	Send(context.Context, domain.DeliveryTask, string) domain.DeliveryResult
}
type Processor struct {
	Store  DeliveryStore
	Sender Sender
	Vault  *security.Vault
	Lease  time.Duration
	Policy domain.RetryPolicy
}

func (p *Processor) Process(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, p.Lease-5*time.Second)
	defer cancel()
	task, claimed, err := p.Store.Claim(ctx, id, p.Lease, p.Policy)
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	var result domain.DeliveryResult
	if !task.Enabled {
		result.Error = "endpoint_disabled"
	} else {
		secret, err := p.Vault.Decrypt(task.SecretEncrypted, task.OrganizationID)
		if err != nil {
			result.Error = "secret_decryption_failed"
		} else {
			result = p.Sender.Send(ctx, task, secret)
		}
	}
	// A canceled execution has unknown external outcome; its durable lease is recovered later.
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return p.Store.Finish(ctx, task, task.Policy.Decide(task.Attempt, result, rand.Float64()))
}
