package api_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"

	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	firstRestaurant  = "00000000-0000-4000-8000-000000000301"
	secondRestaurant = "00000000-0000-4000-8000-000000000302"
	firstFood        = "00000000-0000-4000-8000-000000000601"
	secondFood       = "00000000-0000-4000-8000-000000000602"
	firstOwner       = "00000000-0000-4000-8000-000000000101"
	secondOwner      = "00000000-0000-4000-8000-000000000102"
)

func TestPublicCatalog(t *testing.T) {
	ctx := t.Context()
	restaurantDB := testutil.NewDatabase(t, ctx, "mealflow_restaurant")
	user := testutil.StartUser(t, ctx)
	server := testutil.StartRestaurant(t, ctx, restaurantDB, user)
	gateway := testutil.StartGateway(t, ctx, user, server)
	var restaurants, hours, menus, categories, foods int
	err := restaurantDB.Runtime.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM restaurants),
		(SELECT count(*) FROM restaurant_opening_hours),
		(SELECT count(*) FROM menus),
		(SELECT count(*) FROM food_categories),
		(SELECT count(*) FROM food_items)`).Scan(&restaurants, &hours, &menus, &categories, &foods)
	if err != nil {
		t.Fatal(err)
	}
	if restaurants != 2 || hours != 14 || menus != 2 || categories != 2 || foods != 5 {
		t.Fatalf("unexpected catalog counts: restaurants=%d hours=%d menus=%d categories=%d foods=%d", restaurants, hours, menus, categories, foods)
	}
	t.Logf("seed after migration and seed replay: restaurants=%d hours=%d menus=%d categories=%d foods=%d", restaurants, hours, menus, categories, foods)
	before := catalogSnapshot(t, restaurantDB.Runtime)

	owner := registerAndLogin(t, gateway, "owner-a@example.test", user.OwnerInvitation)
	other := registerAndLogin(t, gateway, "owner-b@example.test", user.OtherInvitation)
	customer := registerAndLogin(t, gateway, "customer@example.test", "")
	if owner.ID != firstOwner || other.ID != secondOwner || owner.Role != "RESTAURANT_OWNER" || other.Role != "RESTAURANT_OWNER" || customer.Role != "CUSTOMER" {
		t.Fatal("User registration did not preserve the reserved identities")
	}

	t.Run("public menu only returns active foods from one restaurant", func(t *testing.T) {
		var profile struct {
			ID       string `json:"id"`
			PickupID string `json:"pickupId"`
			Zone     string `json:"zone"`
		}
		getJSON(t, gateway, "/restaurants/"+firstRestaurant, "", http.StatusOK, &profile)
		if profile.ID != firstRestaurant || profile.PickupID != "REST_01" || profile.Zone != "A" {
			t.Fatalf("incorrect profile: %+v", profile)
		}
		var page menuResponse
		getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu?limit=1", "", http.StatusOK, &page)
		if len(page.Items) != 1 || page.Items[0].FoodID != firstFood || page.Items[0].UnitPriceMinor != 1200 || page.Items[0].Currency != "EUR" || page.NextCursor == "" {
			t.Fatalf("incorrect first menu page: %+v", page)
		}
		var next menuResponse
		getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu?limit=1&cursor="+url.QueryEscape(page.NextCursor), "", http.StatusOK, &next)
		if len(next.Items) != 1 || next.Items[0].FoodID != secondFood || next.NextCursor != "" {
			t.Fatalf("incorrect second menu page: %+v", next)
		}
		var all menuResponse
		getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu", "", http.StatusOK, &all)
		if len(all.Items) != 2 || all.Items[0].FoodID != firstFood || all.Items[1].FoodID != secondFood || all.MenuVersion != 1 {
			t.Fatalf("menu exposed inactive, archived or foreign food: %+v", all)
		}
		var foreign menuResponse
		getJSON(t, gateway, "/restaurants/"+secondRestaurant+"/menu", "", http.StatusOK, &foreign)
		if len(foreign.Items) != 1 || foreign.Items[0].FoodID != "00000000-0000-4000-8000-000000000605" {
			t.Fatalf("foreign restaurant did not preserve its own menu: %+v", foreign)
		}
		var end menuResponse
		getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu?cursor="+secondFood, "", http.StatusOK, &end)
		if end.Items == nil || len(end.Items) != 0 || end.NextCursor != "" {
			t.Fatalf("end of menu must contain a non-null empty array: %+v", end)
		}
		getJSON(t, gateway, "/restaurants/00000000-0000-4000-8000-000000000999/menu", "", http.StatusNotFound, nil)
		getJSON(t, gateway, "/restaurants/"+firstRestaurant+"/menu?limit=101", "", http.StatusBadRequest, nil)
	})

	t.Run("owner list scoped to verified token", func(t *testing.T) {
		for _, tc := range []struct{ name, token, want string }{
			{"first owner", owner.Token, firstRestaurant}, {"second owner", other.Token, secondRestaurant},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var list struct {
					Restaurants []struct {
						ID string `json:"id"`
					} `json:"restaurants"`
				}
				getJSON(t, gateway, "/owner/restaurants", tc.token, http.StatusOK, &list)
				if len(list.Restaurants) != 1 || list.Restaurants[0].ID != tc.want {
					t.Fatalf("owner scope violated: %+v", list)
				}
			})
		}
		getJSON(t, gateway, "/owner/restaurants", "", http.StatusUnauthorized, nil)
		getJSON(t, gateway, "/owner/restaurants", customer.Token, http.StatusForbidden, nil)
		var end struct {
			Restaurants []json.RawMessage `json:"restaurants"`
		}
		getJSON(t, gateway, "/owner/restaurants?limit=1&cursor="+firstRestaurant, owner.Token, http.StatusOK, &end)
		if end.Restaurants == nil || len(end.Restaurants) != 0 {
			t.Fatalf("owner pagination exposed other restaurants: %+v", end)
		}
		getJSON(t, server, "/owner/restaurants", customer.Token, http.StatusForbidden, nil)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server+"/owner/restaurants", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Authenticated-User-ID", firstOwner)
		req.Header.Set("X-User-Role", "RESTAURANT_OWNER")
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusUnauthorized {
			t.Fatalf("forged identity accepted: %d", response.StatusCode)
		}
	})
	if after := catalogSnapshot(t, restaurantDB.Runtime); after != before {
		t.Fatal("catalog reads or denied requests changed persisted rows")
	}
	t.Log("catalog snapshot unchanged after public and owner reads and authentication denials")
}

func catalogSnapshot(t *testing.T, pool *pgxpool.Pool) string {
	t.Helper()
	var snapshot string
	err := pool.QueryRow(t.Context(), `SELECT jsonb_build_array(
		(SELECT jsonb_agg(to_jsonb(r) ORDER BY id) FROM restaurants r),
		(SELECT jsonb_agg(to_jsonb(h) ORDER BY restaurant_id, weekday, opens_at) FROM restaurant_opening_hours h),
		(SELECT jsonb_agg(to_jsonb(m) ORDER BY id) FROM menus m),
		(SELECT jsonb_agg(to_jsonb(c) ORDER BY id) FROM food_categories c),
		(SELECT jsonb_agg(to_jsonb(f) ORDER BY id) FROM food_items f)
	)::text`).Scan(&snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

type menuResponse struct {
	MenuVersion int64 `json:"menuVersion"`
	Items       []struct {
		FoodID         string `json:"foodId"`
		UnitPriceMinor int64  `json:"unitPriceMinor"`
		Currency       string `json:"currency"`
	} `json:"items"`
	NextCursor string `json:"nextCursor"`
}

type account struct{ ID, Role, Token string }

func registerAndLogin(t *testing.T, gateway, email, invite string) account {
	t.Helper()
	const password = "synthetic-password-for-r01"
	var user struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	}
	postJSON(t, gateway+"/auth/register", map[string]string{"email": email, "password": password, "invitationToken": invite}, http.StatusCreated, &user)
	var login struct {
		Token string `json:"accessToken"`
	}
	postJSON(t, gateway+"/auth/login", map[string]string{"email": email, "password": password}, http.StatusOK, &login)
	if login.Token == "" {
		t.Fatal("login did not return token")
	}
	return account{ID: user.ID, Role: user.Role, Token: login.Token}
}

func getJSON(t *testing.T, base, path, token string, status int, dest any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, base+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	checkJSON(t, req, status, dest)
}

func postJSON(t *testing.T, endpoint string, value any, status int, dest any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	checkJSON(t, req, status, dest)
}

func checkJSON(t *testing.T, req *http.Request, status int, dest any) {
	t.Helper()
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != status {
		t.Fatalf("%s %s: expected %d, got %d", req.Method, req.URL.Path, status, response.StatusCode)
	}
	if dest != nil {
		if err := json.NewDecoder(response.Body).Decode(dest); err != nil {
			t.Fatal(err)
		}
	}
}
