package repository

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"github.com/LuuVi2911/mealFlow/dbpool"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository/db"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct{ pool *pgxpool.Pool }

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

func (s *Store) Ready(ctx context.Context) error {
	// This verifies the schema and runtime role, rather than only the TCP connection.
	return dbpool.Ready(ctx, s.pool, "SELECT 1 FROM users, account_invitations, outbox_events WHERE false")
}

type RegistrationTx struct{ queries *db.Queries }

// WithRegistration runs the local registration commands in one transaction.
// The callback performs database work and pure event construction only.
func (s *Store) WithRegistration(ctx context.Context, apply func(*RegistrationTx) error) error {
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		return apply(&RegistrationTx{queries: db.New(tx)})
	})
}

func (t *RegistrationTx) ClaimInvitation(ctx context.Context, digest []byte) (uuid.UUID, domain.Role, error) {
	// Recheck the invitation using a fresh statement clock after obtaining its row lock.
	if _, err := t.queries.LockInvitation(ctx, digest); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, "", domain.ErrInvalidInvitation
		}
		return uuid.Nil, "", fmt.Errorf("lock invitation: %w", err)
	}
	row, err := t.queries.ClaimInvitation(ctx, digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, "", domain.ErrInvalidInvitation
	}
	if err != nil {
		return uuid.Nil, "", fmt.Errorf("claim invitation: %w", err)
	}
	return row.ReservedUserID, domain.Role(row.Role), nil
}

func (t *RegistrationTx) CreateUser(ctx context.Context, id uuid.UUID, email, passwordHash string, role domain.Role) (domain.User, error) {
	row, err := t.queries.CreateUser(ctx, db.CreateUserParams{ID: id, Email: email, PasswordHash: passwordHash, Role: string(role)})
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "users_email_unique" {
		return domain.User{}, domain.ErrEmailConflict
	}
	if err != nil {
		return domain.User{}, fmt.Errorf("create user: %w", err)
	}
	return domain.User{ID: row.ID, Email: row.Email, Role: domain.Role(row.Role), CreatedAt: row.CreatedAt.Time.UTC()}, nil
}

func (t *RegistrationTx) InsertEvent(ctx context.Context, eventID, userID uuid.UUID, topic string, raw []byte) error {
	if err := t.queries.InsertRegistrationEvent(ctx, db.InsertRegistrationEventParams{
		EventID: eventID, AggregateID: userID, Topic: topic, PartitionKey: userID.String(), AggregateVersion: 1, Ordinal: 0, EventBytes: raw,
	}); err != nil {
		return fmt.Errorf("insert registration outbox: %w", err)
	}
	return nil
}

// SeedInvitation preserves reserved identities and existing claims on reruns.
func (s *Store) SeedInvitation(ctx context.Context, id uuid.UUID, role domain.Role, token string, expiresAt time.Time) error {
	if id == uuid.Nil || token == "" || (role != domain.Driver && role != domain.RestaurantOwner) || expiresAt.IsZero() {
		return domain.ErrInvalidInput
	}
	digest := sha256.Sum256([]byte(token))
	return dbpool.WithTx(ctx, s.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		queries := db.New(tx)
		err := queries.SeedInvitation(ctx, db.SeedInvitationParams{
			ReservedUserID: id, Role: string(role), TokenHash: digest[:], ExpiresAt: pgtype.Timestamptz{Time: expiresAt, Valid: true},
		})
		if err != nil {
			return fmt.Errorf("seed invitation: %w", err)
		}
		existing, err := queries.GetInvitationMapping(ctx, id)
		if err != nil {
			return fmt.Errorf("read invitation mapping: %w", err)
		}
		if existing.Role != string(role) || !bytes.Equal(existing.TokenHash, digest[:]) {
			return errors.New("existing invitation mapping differs")
		}
		return nil
	})
}

func (s *Store) FindCredentials(ctx context.Context, email string) (domain.Credentials, error) {
	conn, err := dbpool.Acquire(ctx, s.pool)
	if err != nil {
		return domain.Credentials{}, err
	}
	defer conn.Release()
	row, err := db.New(conn).FindCredentials(ctx, email)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Credentials{}, domain.ErrBadCredentials
	}
	if err != nil {
		return domain.Credentials{}, fmt.Errorf("read credentials: %w", err)
	}
	return domain.Credentials{ID: row.ID, Role: domain.Role(row.Role), PasswordHash: row.PasswordHash}, nil
}
