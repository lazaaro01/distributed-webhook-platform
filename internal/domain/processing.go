package domain

import "time"

type DeliveryTask struct {
	ID, OrganizationID, EventID, EndpointID, URL, Token string
	Payload, SecretEncrypted                            []byte
	Attempt                                             int
	Enabled                                             bool
	Policy                                              RetryPolicy
}
type DeliveryResult struct {
	Status     int
	Duration   time.Duration
	Error      string
	RetryAfter time.Duration
}
type OutboxMessage struct{ ID, DeliveryID, Kind string }
