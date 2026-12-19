package testutil

import (
	"path/filepath"
	"runtime"
	"testing"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/source/file"
)

// MigrateTo exercises an actual version transition on a disposable database.
func MigrateTo(t *testing.T, dsn string, version uint) {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("locate migration fixture")
	}
	source := "file://" + filepath.Join(filepath.Dir(file), "../repository/migrations")
	migrator, err := migrate.New(source, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		sourceErr, dbErr := migrator.Close()
		if sourceErr != nil || dbErr != nil {
			t.Errorf("close migrations: %v %v", sourceErr, dbErr)
		}
	}()
	if err := migrator.Migrate(version); err != nil {
		t.Fatal(err)
	}
}
