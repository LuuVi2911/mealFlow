module github.com/LuuVi2911/mealFlow/api-gateway

go 1.27.5

require (
	github.com/LuuVi2911/mealFlow/contracts v0.0.0
	github.com/go-chi/chi/v5 v5.2.3
	github.com/google/uuid v1.6.0
)

require github.com/golang-jwt/jwt/v5 v5.3.0 // indirect

replace github.com/LuuVi2911/mealFlow/contracts => ../contracts
