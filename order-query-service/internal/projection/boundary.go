package projection

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strconv"
	"strings"

	events "github.com/LuuVi2911/mealFlow/contracts/events/v1"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Boundary contains the captured next Kafka offset for each Order partition.
type Boundary map[int32]int64

func ReadBoundary(input io.Reader) (Boundary, error) {
	offsets := make(Boundary)
	scanner := bufio.NewScanner(input)
	for scanner.Scan() {
		fields := strings.Split(scanner.Text(), ":")
		if len(fields) != 3 || fields[0] != events.OrderTopic {
			return nil, errors.New("invalid Order Query boundary record")
		}
		p, err := strconv.ParseInt(fields[1], 10, 32)
		offset, offsetErr := strconv.ParseInt(fields[2], 10, 64)
		partition := int32(p)
		_, duplicate := offsets[partition]
		if err != nil || offsetErr != nil || p < 0 || offset < 0 || duplicate {
			return nil, errors.New("invalid Order Query partition or offset")
		}
		offsets[partition] = offset
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(offsets) == 0 {
		return nil, errors.New("empty Order Query boundary")
	}
	return offsets, nil
}

func (b Boundary) Adjust(_ context.Context, offsets map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	for partition, current := range offsets[events.OrderTopic] {
		captured, ok := b[partition]
		if !ok {
			return nil, errors.New("Order Query partition missing from snapshot boundary")
		}
		// Once replay advances, retain its committed offset across restart.
		if current.EpochOffset().Offset < captured {
			offsets[events.OrderTopic][partition] = kgo.NewOffset().At(captured)
		}
	}
	return offsets, nil
}
