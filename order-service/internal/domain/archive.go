package domain

import "time"

// ArchiveEntry is an internal diagnostic observation. Broker bytes are never
// used as a customer-facing order representation or re-encoded as an event.
type ArchiveEntry struct {
	Record           BrokerRecord `json:"record"`
	EventID          string       `json:"eventId,omitempty"`
	EventType        string       `json:"eventType,omitempty"`
	EventVersion     int64        `json:"eventVersion,omitempty"`
	Producer         string       `json:"producer,omitempty"`
	AggregateID      string       `json:"aggregateId,omitempty"`
	AggregateVersion int64        `json:"aggregateVersion,omitempty"`
	OrderID          string       `json:"orderId,omitempty"`
	PartitionKey     string       `json:"partitionKey,omitempty"`
	CorrelationID    string       `json:"correlationId,omitempty"`
	CausationID      string       `json:"causationId,omitempty"`
	OccurredAt       time.Time    `json:"occurredAt"`
	RecordedAt       time.Time    `json:"recordedAt"`
	JSONValid        bool         `json:"jsonValid"`
	ContractValid    bool         `json:"contractValid"`
	RouteValid       bool         `json:"routeValid"`
	MetadataValid    bool         `json:"metadataValid"`
	Conflict         bool         `json:"conflict"`
}
