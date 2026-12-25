// Package orderquery defines the common version constraint for order reads.
package orderquery

import (
	"errors"
	"net/url"
	"strconv"

	"github.com/google/uuid"
)

var ErrInvalidMinimum = errors.New("invalid order minimum version")

type Minimum struct {
	OrderID uuid.UUID
	Version int64
}

func ParseMinimum(query url.Values, pathID uuid.UUID) (Minimum, error) {
	ids, hasID := query["orderId"]
	versions, hasVersion := query["minVersion"]
	if !hasID && !hasVersion {
		return Minimum{}, nil
	}
	if len(ids) != 1 || len(versions) != 1 {
		return Minimum{}, ErrInvalidMinimum
	}
	id, err := uuid.Parse(ids[0])
	version, versionErr := strconv.ParseInt(versions[0], 10, 64)
	if err != nil || id == uuid.Nil || versionErr != nil || version < 1 || pathID != uuid.Nil && pathID != id {
		return Minimum{}, ErrInvalidMinimum
	}
	return Minimum{OrderID: id, Version: version}, nil
}
