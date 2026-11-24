package rulebook

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/UrielJaloto/signal-radar/internal/domain/actor"
	"github.com/UrielJaloto/signal-radar/internal/domain/alert"
	"github.com/UrielJaloto/signal-radar/internal/domain/audit"
	"github.com/UrielJaloto/signal-radar/internal/domain/page"
	"github.com/UrielJaloto/signal-radar/internal/domain/tenant"
)

const systemActorID = "system:radar-alert"

var (
	ErrForbidden        = errors.New("forbidden")
	ErrRuleNotFound     = errors.New("alert rule not found")
	ErrWatchNotFound    = errors.New("watch not found")
	ErrRuleLimitReached = errors.New("alert rule limit reached")
)

type RuleRepository interface {
	SaveRule(ctx context.Context, rule alert.Rule, change RuleChange) error
	DeleteRule(ctx context.Context, tenantID, id string, change RuleChange) error
	FindRule(ctx context.Context, tenantID, id string) (alert.Rule, bool, error)
	ListRules(ctx context.Context, tenantID string, cursor page.Cursor, limit page.Limit) ([]alert.Rule, page.Cursor, error)
	CountRules(ctx context.Context, tenantID string) (int, error)
}

type AuditRecorder interface {
	RecordEntry(ctx context.Context, entry audit.Entry) error
}

type Transaction interface {
	Run(ctx context.Context, tenantID string, work func(context.Context) error) error
	LockTenant(ctx context.Context) error
}

type Stamper interface {
	GenerateID() string
	Now() time.Time
}

type SecretIssuer interface {
	IssueSecret() (string, error)
}

type Service struct {
	rules       RuleRepository
	auditor     AuditRecorder
	transaction Transaction
	stamper     Stamper
	secrets     SecretIssuer
}

type auditContext struct {
	tenantID  string
	actorID   string
	requestID string
	requester actor.Actor
}

func NewService(rules RuleRepository, auditor AuditRecorder, transaction Transaction, stamper Stamper, secrets SecretIssuer) *Service {
	return &Service{rules: rules, auditor: auditor, transaction: transaction, stamper: stamper, secrets: secrets}
}

func (s *Service) CreateRule(ctx context.Context, requester actor.Actor, input CreateRuleInput) (CreatedRule, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteAlerts); err != nil {
		return CreatedRule{}, err
	}
	secret, err := s.secrets.IssueSecret()
	if err != nil {
		return CreatedRule{}, fmt.Errorf("issuing signing secret: %w", err)
	}
	rule, err := alert.NewRule(alert.RuleInput{
		ID: s.stamper.GenerateID(), TenantID: requester.TenantID(), WatchID: input.WatchID, Kind: input.Kind,
		Destination: input.Destination, Filters: input.Filters, Secret: secret, IsEnabled: true, CreatedAt: s.stamper.Now(),
	})
	if err != nil {
		return CreatedRule{}, err
	}
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		if err := s.validateCapacity(ctx, requester.TenantID()); err != nil {
			return err
		}
		return s.saveChange(ctx, rule, buildUserAudit(requester), audit.ActionAlertRuleCreated)
	})
	if err != nil {
		return CreatedRule{}, fmt.Errorf("creating alert rule: %w", err)
	}
	return CreatedRule{Rule: toRuleOutput(rule), Secret: secret}, nil
}

func (s *Service) validateCapacity(ctx context.Context, tenantID string) error {
	if err := s.transaction.LockTenant(ctx); err != nil {
		return fmt.Errorf("locking tenant: %w", err)
	}
	count, err := s.rules.CountRules(ctx, tenantID)
	if err != nil {
		return fmt.Errorf("counting alert rules: %w", err)
	}
	if count >= alert.MaximumRulesPerTenant {
		return ErrRuleLimitReached
	}
	return nil
}

func (s *Service) UpdateRule(ctx context.Context, requester actor.Actor, input UpdateRuleInput) (RuleOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteAlerts); err != nil {
		return RuleOutput{}, err
	}
	var updated alert.Rule
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		rule, err := s.findRule(ctx, requester.TenantID(), input.ID)
		if err != nil {
			return err
		}
		if err := applyUpdate(&rule, input, s.stamper.Now()); err != nil {
			return err
		}
		updated = rule
		return s.saveChange(ctx, rule, buildUserAudit(requester), audit.ActionAlertRuleUpdated)
	})
	if err != nil {
		return RuleOutput{}, fmt.Errorf("updating alert rule: %w", err)
	}
	return toRuleOutput(updated), nil
}

func applyUpdate(rule *alert.Rule, input UpdateRuleInput, at time.Time) error {
	if input.Destination != nil {
		if err := rule.ChangeDestination(*input.Destination, at); err != nil {
			return err
		}
	}
	if input.Filters != nil {
		if err := rule.ChangeFilters(*input.Filters, at); err != nil {
			return err
		}
	}
	if input.IsEnabled != nil {
		applyEnabled(rule, *input.IsEnabled, at)
	}
	return nil
}

func applyEnabled(rule *alert.Rule, isEnabled bool, at time.Time) {
	if isEnabled {
		rule.Enable(at)
		return
	}
	rule.Disable(at)
}

func (s *Service) DeleteRule(ctx context.Context, requester actor.Actor, ruleID string) error {
	if err := authorizeRequester(ctx, requester, tenant.PermissionWriteAlerts); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		rule, err := s.findRule(ctx, requester.TenantID(), ruleID)
		if err != nil {
			return err
		}
		change := RuleChange{TenantID: rule.TenantID(), RuleID: rule.ID(), IsDeleted: true, Rule: toRuleOutput(rule)}
		if err := s.rules.DeleteRule(ctx, rule.TenantID(), rule.ID(), change); err != nil {
			return fmt.Errorf("deleting alert rule: %w", err)
		}
		return s.recordEntry(ctx, buildUserAudit(requester), audit.ActionAlertRuleDeleted, rule.ID())
	})
	if err != nil {
		return fmt.Errorf("deleting alert rule: %w", err)
	}
	return nil
}

func (s *Service) FindRule(ctx context.Context, requester actor.Actor, ruleID string) (RuleOutput, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadAlerts); err != nil {
		return RuleOutput{}, err
	}
	var found alert.Rule
	err := s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var findError error
		found, findError = s.findRule(ctx, requester.TenantID(), ruleID)
		return findError
	})
	if err != nil {
		return RuleOutput{}, fmt.Errorf("finding alert rule: %w", err)
	}
	return toRuleOutput(found), nil
}

func (s *Service) ListRules(ctx context.Context, requester actor.Actor, input PageInput) (RulePage, error) {
	if err := authorizeRequester(ctx, requester, tenant.PermissionReadAlerts); err != nil {
		return RulePage{}, err
	}
	cursor, limit, err := page.ParseRequest(input.Cursor, input.Limit)
	if err != nil {
		return RulePage{}, err
	}
	var listed []alert.Rule
	var next page.Cursor
	err = s.transaction.Run(ctx, requester.TenantID(), func(ctx context.Context) error {
		var listError error
		listed, next, listError = s.rules.ListRules(ctx, requester.TenantID(), cursor, limit)
		return listError
	})
	if err != nil {
		return RulePage{}, fmt.Errorf("listing alert rules: %w", err)
	}
	return toRulePage(listed, next), nil
}

func (s *Service) DisableFailingRule(ctx context.Context, input FailingRuleInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := s.transaction.Run(ctx, input.TenantID, func(ctx context.Context) error {
		rule, isFound, err := s.rules.FindRule(ctx, input.TenantID, input.RuleID)
		if err != nil {
			return fmt.Errorf("finding alert rule: %w", err)
		}
		if !isFound || !rule.IsEnabled() {
			return nil
		}
		rule.Disable(s.stamper.Now())
		system := auditContext{tenantID: input.TenantID, actorID: systemActorID, requestID: input.RequestID}
		return s.saveChange(ctx, rule, system, audit.ActionAlertRuleDisabled)
	})
	if err != nil {
		return fmt.Errorf("disabling failing rule: %w", err)
	}
	return nil
}

func (s *Service) findRule(ctx context.Context, tenantID, ruleID string) (alert.Rule, error) {
	rule, isFound, err := s.rules.FindRule(ctx, tenantID, ruleID)
	if err != nil {
		return alert.Rule{}, fmt.Errorf("finding alert rule: %w", err)
	}
	if !isFound {
		return alert.Rule{}, ErrRuleNotFound
	}
	return rule, nil
}

func (s *Service) saveChange(ctx context.Context, rule alert.Rule, origin auditContext, action string) error {
	change := RuleChange{TenantID: rule.TenantID(), RuleID: rule.ID(), Rule: toRuleOutput(rule), Secret: rule.Secret()}
	if err := s.rules.SaveRule(ctx, rule, change); err != nil {
		return fmt.Errorf("saving alert rule: %w", err)
	}
	return s.recordEntry(ctx, origin, action, rule.ID())
}

func (s *Service) recordEntry(ctx context.Context, origin auditContext, action, resourceID string) error {
	entry, err := audit.NewEntry(audit.EntryInput{
		ID: s.stamper.GenerateID(), TenantID: origin.tenantID, ActorID: origin.actorID, Action: action,
		ResourceID: resourceID, RequestID: origin.requestID, ClientAddress: origin.requester.ClientAddress(),
		OccurredAt: s.stamper.Now(),
	})
	if err != nil {
		return err
	}
	if err := s.auditor.RecordEntry(ctx, entry); err != nil {
		return fmt.Errorf("recording audit entry: %w", err)
	}
	return nil
}

func buildUserAudit(requester actor.Actor) auditContext {
	return auditContext{
		tenantID: requester.TenantID(), actorID: requester.FormatActorID(), requestID: requester.RequestID(), requester: requester,
	}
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
