package domain

import "time"

// BrokerRecord retains the bytes and coordinates supplied by the adapter.
// Header keys are bytes too, so persisted encoding can preserve arbitrary data.
type BrokerRecord struct {
	Topic     string         `json:"topic"`
	Partition int32          `json:"partition"`
	Offset    int64          `json:"offset"`
	Key       []byte         `json:"key"`
	Value     []byte         `json:"value"`
	Headers   []BrokerHeader `json:"headers"`
	Timestamp time.Time      `json:"timestamp"`
}

type BrokerHeader struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}
