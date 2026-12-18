package domain

import "time"

// BrokerRecord retains the bytes and coordinates supplied by the adapter.
// Header keys are bytes too, so persisted encoding can preserve arbitrary data.
type BrokerRecord struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []BrokerHeader
	Timestamp time.Time
}

type BrokerHeader struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}
