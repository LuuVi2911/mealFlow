package domain

import (
	"encoding/json"
	"errors"
	"io"

	"github.com/google/uuid"
)

var ErrLeaseLost = errors.New("notification lease is no longer current")

type senderTarget struct {
	RecipientID uuid.UUID `json:"recipientId"`
	Channel     string    `json:"channel"`
}

type SenderFixture struct{ failures map[senderTarget]struct{} }

func ParseSenderFixture(reader io.Reader) (*SenderFixture, error) {
	var data struct {
		Version  int            `json:"version"`
		Failures []senderTarget `json:"failures"`
	}
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&data); err != nil || data.Version != 1 {
		return nil, errors.New("invalid sender fixture")
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing sender fixture data")
	}
	fixture := &SenderFixture{failures: make(map[senderTarget]struct{}, len(data.Failures))}
	for _, target := range data.Failures {
		if _, duplicate := fixture.failures[target]; duplicate || target.RecipientID == uuid.Nil || target.Channel != ChannelInApp {
			return nil, errors.New("invalid or duplicate sender target")
		}
		fixture.failures[target] = struct{}{}
	}
	return fixture, nil
}

func (f *SenderFixture) Fails(recipient uuid.UUID, channel string) bool {
	if f == nil {
		return false
	}
	_, found := f.failures[senderTarget{RecipientID: recipient, Channel: channel}]
	return found
}
