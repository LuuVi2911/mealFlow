package api

import (
	"net/http"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
)

type Service string

const (
	User         Service = "user"
	Order        Service = "order"
	Restaurant   Service = "restaurant"
	Delivery     Service = "delivery"
	Notification Service = "notification"
	Search       Service = "search"
)

func Services() []Service { return []Service{User, Order, Restaurant, Delivery, Notification, Search} }

type policy struct {
	method  string
	path    string
	service Service
	roles   []string
	group   string
	stream  bool
}

func routePolicies() []policy {
	customer := []string{auth.Customer}
	owner := []string{auth.RestaurantOwner}
	driver := []string{auth.Driver}
	recipient := []string{auth.Customer, auth.RestaurantOwner, auth.Driver}
	return []policy{
		{http.MethodPost, "/auth/register", User, nil, "auth", false},
		{http.MethodPost, "/auth/login", User, nil, "auth", false},
		{http.MethodGet, "/restaurants/{id}", Restaurant, nil, "public", false},
		{http.MethodGet, "/restaurants/{id}/menu", Restaurant, nil, "public", false},
		{http.MethodGet, "/search", Search, nil, "public", false},
		{http.MethodPost, "/orders", Order, customer, "customer", false},
		{http.MethodPatch, "/orders/{id}", Order, customer, "customer", false},
		{http.MethodPost, "/orders/{id}/quote", Order, customer, "customer", false},
		{http.MethodPost, "/orders/{id}/checkout", Order, customer, "checkout", false},
		{http.MethodGet, "/orders", Order, customer, "customer", false},
		{http.MethodGet, "/orders/{id}", Order, customer, "customer", false},
		{http.MethodGet, "/orders/{id}/history", Order, customer, "customer", false},
		{http.MethodPost, "/orders/{id}/cancel", Order, customer, "customer", false},
		{http.MethodGet, "/owner/restaurants", Restaurant, owner, "owner", false},
		{http.MethodPatch, "/owner/restaurants/{id}", Restaurant, owner, "owner", false},
		{http.MethodGet, "/owner/restaurants/{id}/foods", Restaurant, owner, "owner", false},
		{http.MethodPost, "/owner/restaurants/{id}/foods", Restaurant, owner, "owner", false},
		{http.MethodPatch, "/owner/restaurants/{id}/foods/{foodId}", Restaurant, owner, "owner", false},
		{http.MethodDelete, "/owner/restaurants/{id}/foods/{foodId}", Restaurant, owner, "owner", false},
		{http.MethodGet, "/owner/restaurants/{id}/orders", Restaurant, owner, "owner", false},
		{http.MethodPost, "/owner/restaurants/{id}/orders/{orderId}/accept", Restaurant, owner, "kitchen", false},
		{http.MethodPost, "/owner/restaurants/{id}/orders/{orderId}/reject", Restaurant, owner, "kitchen", false},
		{http.MethodPost, "/owner/restaurants/{id}/orders/{orderId}/start-preparation", Restaurant, owner, "kitchen", false},
		{http.MethodPost, "/owner/restaurants/{id}/orders/{orderId}/ready", Restaurant, owner, "kitchen", false},
		{http.MethodGet, "/driver/availability", Delivery, driver, "driver-read", false},
		{http.MethodPut, "/driver/availability", Delivery, driver, "driver", false},
		{http.MethodGet, "/driver/offers", Delivery, driver, "driver-read", false},
		{http.MethodPost, "/driver/offers/{offerId}/accept", Delivery, driver, "driver", false},
		{http.MethodPost, "/driver/offers/{offerId}/decline", Delivery, driver, "driver", false},
		{http.MethodGet, "/driver/delivery", Delivery, driver, "driver-read", false},
		{http.MethodPost, "/driver/deliveries/{id}/pickup", Delivery, driver, "driver", false},
		{http.MethodPost, "/driver/deliveries/{id}/start", Delivery, driver, "driver", false},
		{http.MethodPost, "/driver/deliveries/{id}/complete", Delivery, driver, "driver", false},
		{http.MethodPost, "/driver/deliveries/{id}/fail", Delivery, driver, "driver", false},
		{http.MethodGet, "/notifications", Notification, recipient, "recipient", false},
		{http.MethodPost, "/notifications/{id}/read", Notification, recipient, "recipient", false},
		{http.MethodGet, "/notifications/stream", Notification, recipient, "stream", true},
	}
}
