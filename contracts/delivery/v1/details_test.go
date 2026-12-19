package delivery

import (
	"encoding/json"
	"github.com/google/uuid"
	"os"
	"testing"
)

func TestDeliveryDetailsFixture(t *testing.T) {
	raw, err := os.ReadFile("testdata/details-response.json")
	if err != nil {
		t.Fatal(err)
	}
	var details Details
	if err := json.Unmarshal(raw, &details); err != nil {
		t.Fatal(err)
	}
	if details.OrderID == uuid.Nil || details.DeliveryRef == uuid.Nil || details.DestinationID != "HOME_02" || details.Instructions != "Ring once" {
		t.Fatal("invalid delivery details fixture")
	}
}
