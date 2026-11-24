package access

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/apikey"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

var (
	ErrForbidden          = errors.New("forbidden")
	ErrKeyNotFound        = errors.New("api key not found")
	ErrInvalidCredentials = errors.New("invalid credentials")
)

type APIKeyRepository interface {
	SaveKey(ctx context.Context, key apikey.APIKey) error
	FindKeyByHash(ctx context.Context, hash []byte) (apikey.APIKey, bool, error)
	FindKey(ctx context.Context, tenantID, id string) (apikey.APIKey, bool, error)
	ListKeys(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]apikey.APIKey, page.Cursor, error)
	UpdateKey(ctx context.Context, key apikey.APIKey) error
}

type AuditRepository interface {
	RecordEntry(ctx context.Context, entry audit.Entry) error
	ListEntries(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]audit.Entry, page.Cursor, error)
}

type TokenIssuer interface {
	IssueToken() (string, []byte, error)
	HashToken(token string) []byte
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
}

type Stamper interface {
	GenerateID() string
	Now() time.Time
}

type Service struct {
	keys        APIKeyRepository
	audits      AuditRepository
	tokens      TokenIssuer
	transaction Transaction
	stamper     Stamper
}

func NewService(keys APIKeyRepository, audits AuditRepository, tokens TokenIssuer, transaction Transaction, stamper Stamper) *Service {
	return &Service{keys: keys, audits: audits, tokens: tokens, transaction: transaction, stamper: stamper}
}

func (s *Service) IssueKey(ctx context.Context, requester actor.Actor, input IssueKeyInput) (IssuedKey, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionManageAPIKeys); err != nil {
		return IssuedKey{}, err
	}
	if _, err := apikey.ValidateScopes(input.Scopes); err != nil {
		return IssuedKey{}, err
	}
	token, hash, err := s.tokens.IssueToken()
	if err != nil {
		return IssuedKey{}, fmt.Errorf("issuing token: %w", err)
	}
	key, err := apikey.NewAPIKey(apikey.KeyInput{
		ID: s.stamper.GenerateID(), TenantID: requester.TenantID(), Name: input.Name,
		Hash: hash, Scopes: input.Scopes, CreatedAt: s.stamper.Now(),
	})
	if err != nil {
		return IssuedKey{}, err
	}
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		if err := s.keys.SaveKey(ctx, key); err != nil {
			return fmt.Errorf("saving key: %w", err)
		}
		return s.recordEntry(ctx, requester, audit.ActionAPIKeyCreated, key.ID())
	})
	if err != nil {
		return IssuedKey{}, fmt.Errorf("issuing key: %w", err)
	}
	return IssuedKey{Key: toKeyOutput(key), Token: token}, nil
}

func (s *Service) RevokeKey(ctx context.Context, requester actor.Actor, keyID string) error {
	if err := authorizeRequester(ctx, requester, tenant.PermissionManageAPIKeys); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		key, err := s.findKey(ctx, requester.TenantID(), keyID)
		if err != nil {
			return err
		}
		if err := key.Revoke(s.stamper.Now()); err != nil {
			return err
		}
		if err := s.keys.UpdateKey(ctx, key); err != nil {
			return fmt.Errorf("updating key: %w", err)
		}
		return s.recordEntry(ctx, requester, audit.ActionAPIKeyRevoked, key.ID())
	})
	if err != nil {
		return fmt.Errorf("revoking key: %w", err)
	}
	return nil
}

func (s *Service) ListKeys(ctx context.Context, requester actor.Actor, input PageInput) (KeyPage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionManageAPIKeys); err != nil {
		return KeyPage{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return KeyPage{}, err
	}
	var keys []apikey.APIKey
	var next page.Cursor
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var listError error
		keys, next, listError = s.keys.ListKeys(ctx, requester.TenantID(), cursor, limit)
		return listError
	})
	if err != nil {
		return KeyPage{}, fmt.Errorf("listing keys: %w", err)
	}
	return toKeyPage(keys, next), nil
}

func (s *Service) AuthenticateKey(ctx context.Context, token string) (KeyPrincipal, error) {
	if err := ctx.Err(); err != nil {
		return KeyPrincipal{}, err
	}
	if err := apikey.ValidateTokenFormat(token); err != nil {
		return KeyPrincipal{}, err
	}
	key, isFound, err := s.keys.FindKeyByHash(ctx, s.tokens.HashToken(token))
	if err != nil {
		return KeyPrincipal{}, fmt.Errorf("finding key: %w", err)
	}
	if !isFound || key.IsRevoked() {
		return KeyPrincipal{}, ErrInvalidCredentials
	}
	return KeyPrincipal{KeyID: key.ID(), TenantID: key.TenantID(), Scopes: key.Scopes()}, nil
}

func (s *Service) RecordKeyUse(ctx context.Context, input KeyUseInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		key, err := s.findKey(ctx, input.TenantID, input.KeyID)
		if err != nil {
			return err
		}
		if !key.RecordUse(s.stamper.Now()) {
			return nil
		}
		return s.keys.UpdateKey(ctx, key)
	})
	if err != nil {
		return fmt.Errorf("recording key use: %w", err)
	}
	return nil
}

func (s *Service) ListAudit(ctx context.Context, requester actor.Actor, input PageInput) (AuditPage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadAudit); err != nil {
		return AuditPage{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return AuditPage{}, err
	}
	var entries []audit.Entry
	var next page.Cursor
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var listError error
		entries, next, listError = s.audits.ListEntries(ctx, requester.TenantID(), cursor, limit)
		return listError
	})
	if err != nil {
		return AuditPage{}, fmt.Errorf("listing audit entries: %w", err)
	}
	return toAuditPage(entries, next), nil
}

func (s *Service) findKey(ctx context.Context, tenantID, keyID string) (apikey.APIKey, error) {
	key, isFound, err := s.keys.FindKey(ctx, tenantID, keyID)
	if err != nil {
		return apikey.APIKey{}, fmt.Errorf("finding key: %w", err)
	}
	if !isFound {
		return apikey.APIKey{}, ErrKeyNotFound
	}
	return key, nil
}

func (s *Service) recordEntry(ctx context.Context, requester actor.Actor, action, resourceID string) error {
	entry, err := audit.NewEntry(audit.EntryInput{
		ID: s.stamper.GenerateID(), TenantID: requester.TenantID(), ActorID: requester.FormatActorID(), Action: action,
		ResourceID: resourceID, RequestID: requester.RequestID(), ClientAddress: requester.ClientAddress(),
		OccurredAt: s.stamper.Now(),
	})
	if err != nil {
		return err
	}
	if err := s.audits.RecordEntry(ctx, entry); err != nil {
		return fmt.Errorf("recording audit entry: %w", err)
	}
	return nil
}

func authorizeRequester(ctx context.Context, requester actor.Actor, permission string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !requester.IsAllowed(permission) {
		return ErrForbidden
	}
	return nil
}
