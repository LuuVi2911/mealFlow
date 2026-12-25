// Package recovery defines the private participant lookup contract.
package recovery

import "github.com/google/uuid"

type State string

const (
	Absent      State = "ABSENT"
	Pending     State = "PENDING"
	Applied     State = "APPLIED"
	Quarantined State = "QUARANTINED"
)

// Outcomes carries the original event bytes, encoded as base64 in JSON.
type Response struct {
	OrderID   uuid.UUID `json:"orderId"`
	RequestID string    `json:"requestId"`
	State     State     `json:"state"`
	Outcomes  [][]byte  `json:"outcomes"`
}
