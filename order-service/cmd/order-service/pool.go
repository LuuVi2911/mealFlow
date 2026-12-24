package main

import (
	"context"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/jackc/pgx/v5/pgxpool"
)

const archiveLimit = dbpool.ArchiveLimit

func orderPoolConfig(ctx context.Context, dsn string) (*pgxpool.Config, error) {
	return dbpool.Config(ctx, dsn, "ORDER")
}
