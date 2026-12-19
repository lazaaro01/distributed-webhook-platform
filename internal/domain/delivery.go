package domain

import "time"

type Delivery struct {
	ID                 string     `json:"id"`
	EventID            string     `json:"event_id"`
	EndpointID         string     `json:"endpoint_id"`
	Status             string     `json:"status"`
	Attempts           int        `json:"attempts"`
	MaxAttempts        *int       `json:"max_attempts"`
	NextAttemptAt      time.Time  `json:"next_attempt_at"`
	LastResponseStatus *int       `json:"last_response_status"`
	LastError          *string    `json:"last_error"`
	ReplayOf           *string    `json:"replay_of"`
	DeadLetterAt       *time.Time `json:"dead_letter_at"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}
type DeliveryAttempt struct {
	ID             string    `json:"id"`
	DeliveryID     string    `json:"delivery_id"`
	AttemptNumber  int       `json:"attempt_number"`
	ResponseStatus *int      `json:"response_status"`
	DurationMS     *int64    `json:"duration_ms"`
	ErrorMessage   *string   `json:"error_message"`
	AttemptedAt    time.Time `json:"attempted_at"`
}
type Replay struct {
	DeliveryID         string `json:"delivery_id"`
	OriginalDeliveryID string `json:"original_delivery_id"`
	Status             string `json:"status"`
}
