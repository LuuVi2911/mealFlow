package domain

import (
	"strings"
	"testing"
)

func TestDriverFixture(t *testing.T) {
	routes, err := ParseRouteTable(strings.NewReader(`{"routeVersion":1,"currency":"EUR","locations":[{"id":"REST_01","zone":"A","kind":"PICKUP"},{"id":"HOME_01","zone":"A","kind":"DESTINATION"},{"id":"HOME_02","zone":"B","kind":"DESTINATION"}],"routes":[{"fromZone":"A","toZone":"A","distanceMeters":1000,"feeMinor":250,"estimatedMinutes":8}]}`))
	if err != nil {
		t.Fatal(err)
	}
	valid := `{"version":1,"drivers":[{"driverId":"00000000-0000-4000-8000-000000000201","zoneId":"A"},{"driverId":"00000000-0000-4000-8000-000000000202","zoneId":"A"}]}`
	fixture, err := ParseDriverFixture(strings.NewReader(valid), routes)
	if err != nil || len(fixture) != 2 {
		t.Fatalf("valid same-zone scenario rejected: %v", err)
	}
	for _, test := range []struct{ name, raw string }{{"unknown zone", `{"version":1,"drivers":[{"driverId":"00000000-0000-4000-8000-000000000201","zoneId":"Z"}]}`}, {"duplicate driver", `{"version":1,"drivers":[{"driverId":"00000000-0000-4000-8000-000000000201","zoneId":"A"},{"driverId":"00000000-0000-4000-8000-000000000201","zoneId":"B"}]}`}, {"version", `{"version":2,"drivers":[{"driverId":"00000000-0000-4000-8000-000000000201","zoneId":"A"}]}`}} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := ParseDriverFixture(strings.NewReader(test.raw), routes); err == nil {
				t.Fatal("invalid seed fixture accepted")
			}
		})
	}
}
