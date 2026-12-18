package quotes_test

import (
	"encoding/json"
	"os"
	"testing"

	quotes "github.com/LuuVi2911/mealFlow/contracts/quotes/v1"
)

func TestRestaurantQuoteFixture(t *testing.T) {
	requestBytes, err := os.ReadFile("testdata/restaurant-request.json")
	if err != nil {
		t.Fatal(err)
	}
	responseBytes, err := os.ReadFile("testdata/restaurant-response.json")
	if err != nil {
		t.Fatal(err)
	}
	var request quotes.RestaurantRequest
	var response quotes.RestaurantQuote
	if err := json.Unmarshal(requestBytes, &request); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(responseBytes, &response); err != nil {
		t.Fatal(err)
	}
	if response.MenuVersion != 1 || response.PickupID != "REST_01" || response.PickupZone != "A" || response.ValidUntil.IsZero() || len(request.Items) != 2 || len(response.Items) != len(request.Items) {
		t.Fatal("incomplete restaurant quote contract fixture")
	}
	var subtotal int64
	for i, item := range response.Items {
		if item.FoodID != request.Items[i].FoodID || item.Quantity != request.Items[i].Quantity || item.Currency != response.Currency || item.FoodVersion < 1 || item.Options == nil || len(item.Options) != len(request.Items[i].OptionIDs) {
			t.Fatalf("restaurant quote fixture line %d does not match request", i)
		}
		subtotal += item.UnitPriceMinor * int64(item.Quantity)
	}
	if subtotal != response.SubtotalMinor || subtotal != 3600 {
		t.Fatal("incorrect restaurant quote fixture subtotal")
	}
}
