package domain

import "time"

type RetryPolicy struct {
	MaxAttempts  int
	Initial, Max time.Duration
	Multiplier   int
}

func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{MaxAttempts: 8, Initial: 5 * time.Second, Max: time.Hour, Multiplier: 2}
}
func (p RetryPolicy) Valid() bool {
	return p.MaxAttempts >= 1 && p.MaxAttempts <= 100 && p.Initial >= 10*time.Millisecond && p.Initial <= p.Max && p.Max <= time.Hour && p.Multiplier >= 2 && p.Multiplier <= 10
}

// Delay uses equal jitter and saturating multiplication. attempt is the completed attempt.
func (p RetryPolicy) Delay(attempt int, sample float64) time.Duration {
	delay := p.Initial
	for i := 1; i < attempt && delay < p.Max; i++ {
		if delay > p.Max/time.Duration(p.Multiplier) {
			delay = p.Max
		} else {
			delay *= time.Duration(p.Multiplier)
		}
	}
	if delay > p.Max {
		delay = p.Max
	}
	if sample < 0 {
		sample = 0
	}
	if sample > 1 {
		sample = 1
	}
	return delay/2 + time.Duration(float64(delay-delay/2)*sample)
}

type DeliveryOutcome struct {
	Result DeliveryResult
	Status string
	Delay  time.Duration
}

func (p RetryPolicy) Decide(attempt int, r DeliveryResult, sample float64) DeliveryOutcome {
	out := DeliveryOutcome{Result: r, Status: "failed"}
	if r.Status >= 200 && r.Status < 300 && r.Error == "" {
		out.Status = "succeeded"
		return out
	}
	if r.Error == "destination_rejected" || r.Error == "invalid_destination" || r.Error == "endpoint_disabled" || r.Error == "secret_decryption_failed" {
		return out
	}
	if (r.Status >= 300 && r.Status < 400) || (r.Status >= 400 && r.Status < 500 && r.Status != 408 && r.Status != 429) {
		return out
	}
	retry := r.Status == 408 || r.Status == 429 || (r.Status >= 500 && r.Status <= 599) || r.Error == "connection_error" || r.Error == "timeout" || r.Error == "response_read_error" || r.Error == "interrupted_unknown_outcome"
	if !retry {
		return out
	}
	if attempt >= p.MaxAttempts {
		out.Status = "dead_letter"
		return out
	}
	out.Status = "retrying"
	out.Delay = p.Delay(attempt, sample)
	if r.Status == 429 && r.RetryAfter > out.Delay {
		out.Delay = r.RetryAfter
		if out.Delay > p.Max {
			out.Delay = p.Max
		}
	}
	return out
}
