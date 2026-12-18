package application

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"os"
	"time"

	auth "github.com/LuuVi2911/mealFlow/contracts/auth/v1"
	"github.com/LuuVi2911/mealFlow/user-service/internal/domain"
	"github.com/LuuVi2911/mealFlow/user-service/internal/repository"
	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

type Login struct {
	store     *repository.Store
	key       ed25519.PrivateKey
	now       func() time.Time
	dummyHash []byte
}
type LoginResult struct {
	AccessToken string `json:"accessToken"`
	TokenType   string `json:"tokenType"`
	ExpiresIn   int64  `json:"expiresIn"`
}

func NewLogin(store *repository.Store, key ed25519.PrivateKey, now func() time.Time) (*Login, error) {
	if len(key) != ed25519.PrivateKeySize {
		return nil, errors.New("invalid Ed25519 signing key")
	}
	if now == nil {
		now = time.Now
	}
	dummyHash, err := bcrypt.GenerateFromPassword([]byte("invalid-credential-placeholder"), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}
	return &Login{store: store, key: append(ed25519.PrivateKey(nil), key...), now: now, dummyHash: dummyHash}, nil
}

func (l *Login) Authenticate(ctx context.Context, inputEmail, password string) (LoginResult, error) {
	email, err := domain.NormalizeEmail(inputEmail)
	if err != nil || len(password) > 72 || len(password) == 0 {
		return LoginResult{}, domain.ErrBadCredentials
	}
	account, err := l.store.FindCredentials(ctx, email)
	if errors.Is(err, domain.ErrBadCredentials) {
		// Match the expensive password verification path for unknown accounts.
		_ = bcrypt.CompareHashAndPassword(l.dummyHash, []byte(password))
		return LoginResult{}, domain.ErrBadCredentials
	}
	if err != nil {
		return LoginResult{}, err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(account.PasswordHash), []byte(password)); err != nil {
		return LoginResult{}, domain.ErrBadCredentials
	}
	now := l.now().UTC()
	claims := auth.Claims{Role: string(account.Role), RegisteredClaims: jwt.RegisteredClaims{
		Subject: account.ID.String(), Issuer: auth.Issuer, Audience: jwt.ClaimStrings{auth.Audience},
		IssuedAt: jwt.NewNumericDate(now), ExpiresAt: jwt.NewNumericDate(now.Add(auth.Lifetime)),
	}}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(l.key)
	if err != nil {
		return LoginResult{}, err
	}
	return LoginResult{AccessToken: signed, TokenType: "Bearer", ExpiresIn: int64(auth.Lifetime / time.Second)}, nil
}

func LoadPrivateKey(path string) (ed25519.PrivateKey, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("read JWT private key")
	}
	block, rest := pem.Decode(raw)
	if block == nil || block.Type != "PRIVATE KEY" || len(rest) != 0 {
		return nil, errors.New("JWT signing key must be PKCS#8 PEM")
	}
	value, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errors.New("parse JWT private key")
	}
	key, ok := value.(ed25519.PrivateKey)
	if !ok {
		return nil, errors.New("JWT private key must use Ed25519")
	}
	return key, nil
}
