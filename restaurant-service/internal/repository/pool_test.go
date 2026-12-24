package repository_test

import (
	"testing"

	"github.com/LuuVi2911/mealFlow/dbpool/pooltest"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/repository/migrations"
	"github.com/LuuVi2911/mealFlow/restaurant-service/internal/testutil"
)

func TestPoolAdmission(t *testing.T) {
	database := testutil.NewDatabase(t, t.Context(), "x05")
	if err := migrations.Up(database.MigrationURL); err != nil {
		t.Fatal(err)
	}
	pooltest.Check(t, database.Runtime, repository.New(database.Runtime).Ready)
}
