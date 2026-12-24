package repository_test

import (
	"testing"

	"github.com/LuuVi2911/mealFlow/dbpool/pooltest"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/repository"
	"github.com/LuuVi2911/mealFlow/notification-service/internal/testutil"
)

func TestPoolAdmission(t *testing.T) {
	database := testutil.NewDatabase(t, t.Context())
	pooltest.Check(t, database.Runtime, repository.New(database.Runtime).Ready)
}
