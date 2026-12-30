// Package governance provides the budget evaluation and decision engine
package governance

import (
	"context"
	"fmt"
	"strings"

	"github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
)

// Decision represents the result of governance evaluation
type Decision string

const (
	DecisionAllow              Decision = "allow"
	DecisionVirtualKeyNotFound Decision = "virtual_key_not_found"
	DecisionVirtualKeyBlocked  Decision = "virtual_key_blocked"
	DecisionRateLimited        Decision = "rate_limited"
	DecisionBudgetExceeded     Decision = "budget_exceeded"
	DecisionTokenLimited       Decision = "token_limited"
	DecisionRequestLimited     Decision = "request_limited"
	DecisionModelBlocked       Decision = "model_blocked"
	DecisionProviderBlocked    Decision = "provider_blocked"
	DecisionMCPToolBlocked     Decision = "mcp_tool_blocked"
	// DecisionMissingServiceID is returned when the requested model has no billing service
	// linked on config_models, so its spend cannot be attributed or limited.
	DecisionMissingServiceID Decision = "missing_service_id"
	// DecisionAccountAmbiguous is returned when an organization maps to more than one billing
	// account, making the account-scoped spend limits impossible to resolve.
	DecisionAccountAmbiguous Decision = "account_ambiguous"
	// DecisionWalletInsufficient is returned when the leaf billing account has no eligible
	// wallet, or a prepaid wallet has no remaining funds.
	DecisionWalletInsufficient Decision = "wallet_insufficient"
	// DecisionMissingAccount is returned when the org has no billing account, so the
	// request cannot be rated.
	DecisionMissingAccount Decision = "missing_account"
	// DecisionMissingAccountExternalID is returned when the org maps to exactly one billing
	// account but that account has no external_id, so usage cannot be published for rating.
	DecisionMissingAccountExternalID Decision = "missing_account_external_id"
)

// EvaluationRequest contains the context for evaluating a request
type EvaluationRequest struct {
	VirtualKey    string                `json:"virtual_key"` // Virtual key value
	Provider      schemas.ModelProvider `json:"provider"`
	Model         string                `json:"model"`
	UserID        string                `json:"user_id,omitempty"`         // Auth user ID (enterprise). Alone triggers VK budget skip when no tenant.
	BillingUserID string                `json:"billing_user_id,omitempty"` // Body user_id for budgetusage__m.user_id checks
}

// requestBalanceStore is implemented by stores that can check requests against live amounts.
type requestBalanceStore interface {
	LoadRequestBalances(ctx *schemas.BifrostContext, request *EvaluationRequest, userIDs []string, orgID string)
}

type scopedAccessStore interface {
	ResolveOrgUnitHierarchyIDs(userIDs ...string) []string
	GetOrgUnitAllowedModelConfigs(orgUnitIDs []string) []configstoreTables.TableAllowedModelConfig
	GetOrgUnitProviderAccessPolicy(orgUnitIDs []string) *configstoreTables.ProviderAccessPolicyRT
	ResolveGovernanceUserID(userIDs ...string) string
	GetUserAllowedModelConfigs(userID string) []configstoreTables.TableAllowedModelConfig
	GetUserProviderAccessPolicy(userID string) *configstoreTables.ProviderAccessPolicyRT
}

type scopedAccessPolicies struct {
	orgUnitModelConfigs   []configstoreTables.TableAllowedModelConfig
	orgUnitProviderPolicy *configstoreTables.ProviderAccessPolicyRT
	userModelConfigs      []configstoreTables.TableAllowedModelConfig
	userProviderPolicy    *configstoreTables.ProviderAccessPolicyRT
}

// ModelDenialScope names the layer that denied a model. It is set alongside
// DecisionModelBlocked so callers never infer the layer from the reason text,
// which embeds the model name.
type ModelDenialScope string

const (
	// ModelDenialScopeNone means the model was not denied.
	ModelDenialScopeNone ModelDenialScope = ""
	// ModelDenialScopeUnknown means the model was denied without a resolvable layer.
	ModelDenialScopeUnknown ModelDenialScope = "unknown"
	// ModelDenialScopeOrganization means an organization-level rule denied the model.
	ModelDenialScopeOrganization ModelDenialScope = "organization"
	// ModelDenialScopeOrganizationalUnit means a department or team rule denied the model.
	ModelDenialScopeOrganizationalUnit ModelDenialScope = "organizational_unit"
	// ModelDenialScopeUser means a user-level rule denied the model.
	ModelDenialScopeUser ModelDenialScope = "user"
	// ModelDenialScopeVirtualKey means the virtual key's own rule denied the model.
	ModelDenialScopeVirtualKey ModelDenialScope = "virtual_key"
)

// EvaluationResult contains the complete result of governance evaluation
type EvaluationResult struct {
	Decision         Decision                           `json:"decision"`
	Reason           string                             `json:"reason"`
	ModelDenialScope ModelDenialScope                   `json:"model_denial_scope,omitempty"` // Set only for DecisionModelBlocked
	VirtualKey       *configstoreTables.TableVirtualKey `json:"virtual_key,omitempty"`
	RateLimitInfo    *configstoreTables.TableRateLimit  `json:"rate_limit_info,omitempty"`
	BudgetInfo       []*configstoreTables.TableBudget   `json:"budget_info,omitempty"` // All budgets in hierarchy
	UsageInfo        *UsageInfo                         `json:"usage_info,omitempty"`
}

// UsageInfo represents current usage levels for rate limits and budgets
type UsageInfo struct {
	// Rate limit usage
	TokensUsedMinute   int64 `json:"tokens_used_minute"`
	TokensUsedHour     int64 `json:"tokens_used_hour"`
	TokensUsedDay      int64 `json:"tokens_used_day"`
	RequestsUsedMinute int64 `json:"requests_used_minute"`
	RequestsUsedHour   int64 `json:"requests_used_hour"`
	RequestsUsedDay    int64 `json:"requests_used_day"`

	// Budget usage
	VKBudgetUsage       int64 `json:"vk_budget_usage"`
	TeamBudgetUsage     int64 `json:"team_budget_usage"`
	CustomerBudgetUsage int64 `json:"customer_budget_usage"`
}

// BudgetResolver provides decision logic for the new hierarchical governance system
type BudgetResolver struct {
	store                   GovernanceStore
	logger                  schemas.Logger
	modelCatalog            *modelcatalog.ModelCatalog
	governanceInMemoryStore InMemoryStore
}

// NewBudgetResolver creates a new budget-based governance resolver
func NewBudgetResolver(store GovernanceStore, modelCatalog *modelcatalog.ModelCatalog, logger schemas.Logger, governanceInMemoryStore InMemoryStore) *BudgetResolver {
	return &BudgetResolver{
		store:                   store,
		logger:                  logger,
		modelCatalog:            modelCatalog,
		governanceInMemoryStore: governanceInMemoryStore,
	}
}

// EvaluateModelAndProviderRequest evaluates provider-level and model-level rate limits.
// This applies even when virtual keys are disabled or not present. Spend limits are not
// checked here — they live entirely on BudgetUsage (see EvaluateBudgetUsageRequest).
func (r *BudgetResolver) EvaluateModelAndProviderRequest(ctx *schemas.BifrostContext, provider schemas.ModelProvider, model string) *EvaluationResult {
	// Create evaluation request for the checks
	request := &EvaluationRequest{
		Provider: provider,
		Model:    model,
	}
	// 1. Check provider-level rate limits FIRST (before model-level checks)
	if provider != "" {
		if decision, err := r.store.CheckProviderRateLimit(ctx, request, nil, nil); err != nil || isRateLimitViolation(decision) {
			return &EvaluationResult{
				Decision: decision,
				Reason:   fmt.Sprintf("Provider-level rate limit check failed: %s", reasonFromErr(err, decision)),
			}
		}
	}
	// 2. Check model-level rate limits (after provider-level checks)
	if model != "" {
		if decision, err := r.store.CheckModelRateLimit(ctx, request, nil, nil); err != nil || isRateLimitViolation(decision) {
			return &EvaluationResult{
				Decision: decision,
				Reason:   fmt.Sprintf("Model-level rate limit check failed: %s", reasonFromErr(err, decision)),
			}
		}
	}
	// All provider-level and model-level checks passed
	return &EvaluationResult{
		Decision: DecisionAllow,
		Reason:   "Request allowed by governance policy (provider-level and model-level checks passed)",
	}
}

// EvaluateOrgHierarchyRequest evaluates org-scoped rate limits, walking org → parent → … → root.
func (r *BudgetResolver) EvaluateOrgHierarchyRequest(ctx *schemas.BifrostContext, orgID string, request *EvaluationRequest) *EvaluationResult {
	if orgID == "" {
		return &EvaluationResult{
			Decision: DecisionAllow,
			Reason:   "No org ID provided, skipping org-level checks",
		}
	}
	if decision, err := r.store.CheckOrgHierarchyRateLimit(ctx, orgID, request, nil, nil); err != nil || isRateLimitViolation(decision) {
		return &EvaluationResult{
			Decision: decision,
			Reason:   fmt.Sprintf("Org-level rate limit exceeded: %s", reasonFromErr(err, decision)),
		}
	}
	return &EvaluationResult{
		Decision: DecisionAllow,
		Reason:   "Org-level checks passed",
	}
}

// EvaluateBudgetUsageRequest enforces every spend limit that applies to a request, reading
// BudgetUsage (budgetusage__m) only. MPilot Rating owns the usage numbers; the gateway just
// compares them against their limits, in order of increasing scope:
//
//  1. the billing service behind the requested model (a model with no service cannot be rated),
//  2. the provider,
//  3. the billing users on the key and the request,
//  4. the org-unit chain of those users (independent of user-scoped BudgetUsage),
//  5. the billing account of the key's organization and each of its ancestors,
//  6. the leaf account must have external_id (rating's billingAccountRef),
//  7. a funded prepaid wallet on the leaf account (when that account is prepaid).
func (r *BudgetResolver) EvaluateBudgetUsageRequest(ctx *schemas.BifrostContext, request *EvaluationRequest, vk *configstoreTables.TableVirtualKey) *EvaluationResult {
	if request == nil {
		return &EvaluationResult{
			Decision: DecisionAllow,
			Reason:   "No evaluation request, skipping budget usage checks",
		}
	}

	// The virtual key's scope org wins. Otherwise use the org already stamped on the
	// request (the JWT morgId), which is the same org usage publish bills against.
	orgID := billingOrgID(ctx, vk)
	accountIDs := r.store.BillingAccountIDs(orgID)
	virtualKeyUserID := ""
	if vk != nil && vk.UserID != nil {
		virtualKeyUserID = strings.TrimSpace(*vk.UserID)
	}
	userIDs := uniqueNonEmptyStrings(virtualKeyUserID, request.UserID, request.BillingUserID)
	if store, ok := r.store.(requestBalanceStore); ok {
		store.LoadRequestBalances(ctx, request, userIDs, orgID)
	}

	// 1. Billing service behind the model.
	if model := strings.TrimSpace(request.Model); model != "" {
		serviceID := strings.TrimSpace(r.store.ResolveConfigModelServiceID(request.Provider, model))
		if serviceID == "" {
			return &EvaluationResult{
				Decision:   DecisionMissingServiceID,
				Reason:     fmt.Sprintf("Model '%s' is not mapped to a billing service", model),
				VirtualKey: vk,
			}
		}
		if decision, err := r.store.CheckServiceBudgetUsage(ctx, serviceID, accountIDs, request, nil); err != nil || isBudgetViolation(decision) {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Service-level budget exceeded: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	// 2. Provider.
	if providerID := strings.TrimSpace(r.store.ResolveConfigProviderID(request.Provider)); providerID != "" {
		if decision, err := r.store.CheckProviderBudgetUsage(ctx, providerID, accountIDs, request, nil); err != nil || isBudgetViolation(decision) {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Provider-level budget exceeded: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	// 3. Billing users: the key's own user plus any user carried on the request.
	for _, userID := range userIDs {
		if decision, err := r.store.CheckUserBudgetUsage(ctx, userID, accountIDs, request, nil); err != nil || isBudgetViolation(decision) {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("User-level budget exceeded: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	// 4. Org-unit hierarchy (independent of user-scoped BudgetUsage).
	if decision, err := r.store.CheckOrgUnitHierarchyBudgetUsage(ctx, userIDs, accountIDs, request, nil); err != nil || isBudgetViolation(decision) {
		return &EvaluationResult{
			Decision:   decision,
			Reason:     fmt.Sprintf("Org-unit budget exceeded: %s", reasonFromErr(err, decision)),
			VirtualKey: vk,
		}
	}

	// 5. Account hierarchy of the key's organization.
	if orgID != "" {
		decision, err := r.store.CheckAccountHierarchyBudgetUsage(ctx, orgID, request, nil)
		if decision == DecisionAccountAmbiguous {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Account hierarchy could not be resolved: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
		if err != nil || isBudgetViolation(decision) {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Account-level budget exceeded: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	// 6. A billing account with external_id is required to publish usage for rating.
	if orgID != "" {
		decision, err := r.store.CheckLeafAccountExternalID(orgID)
		if decision == DecisionAccountAmbiguous {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Account hierarchy could not be resolved: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
		if decision == DecisionMissingAccount {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Billing account was not found: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
		if decision == DecisionMissingAccountExternalID {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Billing account has no external_id: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	// 7. The leaf account must have an eligible wallet. Prepaid wallets must also have funds.
	if orgID != "" {
		serviceID := strings.TrimSpace(r.store.ResolveConfigModelServiceID(request.Provider, request.Model))
		decision, err := r.store.CheckPrepaidWallet(ctx, orgID, serviceID)
		if decision == DecisionAccountAmbiguous {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Account hierarchy could not be resolved: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
		if decision == DecisionMissingAccount {
			return &EvaluationResult{
				Decision:   decision,
				Reason:     fmt.Sprintf("Billing account was not found: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
		if err != nil || decision == DecisionWalletInsufficient {
			return &EvaluationResult{
				Decision:   DecisionWalletInsufficient,
				Reason:     fmt.Sprintf("Wallet check failed: %s", reasonFromErr(err, decision)),
				VirtualKey: vk,
			}
		}
	}

	return &EvaluationResult{
		Decision:   DecisionAllow,
		Reason:     "Budget usage checks passed",
		VirtualKey: vk,
	}
}

// billingOrgID is the organization whose account and wallet pay for this request.
// The virtual key's scope org takes precedence. The org stamped on the request is the
// fallback, matching the org InferenceUsage publish uses.
func billingOrgID(ctx *schemas.BifrostContext, vk *configstoreTables.TableVirtualKey) string {
	if vk != nil {
		if orgID := vk.GovernanceScopeOrgIDString(); orgID != "" {
			return orgID
		}
	}
	if ctx == nil {
		return ""
	}
	orgID, _ := ctx.Value(schemas.BifrostContextKeyGovernanceOrgID).(string)
	return strings.TrimSpace(orgID)
}

// isModelRequired checks if the requested model is required for this request
func (r *BudgetResolver) isModelRequired(requestType schemas.RequestType) bool {
	// Here we will have to check for some requests which do not need model
	// For example, batches, container, files, videos, passthrough requests
	// For these requests, we will only check for provider filtering
	if requestType == schemas.ListModelsRequest || requestType == schemas.MCPToolExecutionRequest || requestType == schemas.BatchCreateRequest || requestType == schemas.BatchListRequest || requestType == schemas.BatchRetrieveRequest || requestType == schemas.BatchCancelRequest || requestType == schemas.BatchResultsRequest || requestType == schemas.FileUploadRequest || requestType == schemas.FileListRequest || requestType == schemas.FileRetrieveRequest || requestType == schemas.FileDeleteRequest || requestType == schemas.FileContentRequest || requestType == schemas.ContainerCreateRequest || requestType == schemas.ContainerListRequest || requestType == schemas.ContainerRetrieveRequest || requestType == schemas.ContainerDeleteRequest || requestType == schemas.ContainerFileCreateRequest || requestType == schemas.ContainerFileListRequest || requestType == schemas.ContainerFileRetrieveRequest || requestType == schemas.ContainerFileContentRequest || requestType == schemas.ContainerFileDeleteRequest || requestType == schemas.VideoRetrieveRequest || requestType == schemas.VideoDownloadRequest || requestType == schemas.VideoListRequest || requestType == schemas.VideoDeleteRequest || requestType == schemas.VideoRemixRequest || requestType == schemas.PassthroughRequest || requestType == schemas.PassthroughStreamRequest {
		return false
	}
	return true
}

// EvaluateVirtualKeyRequest evaluates virtual key-specific checks: validation, provider/model
// filtering, and rate limits. Spend limits are not evaluated here — they live on BudgetUsage.
// skipRateLimits is true when rate limits must be bypassed (metadata calls, or user auth where
// user governance owns the limits).
func (r *BudgetResolver) EvaluateVirtualKeyRequest(ctx *schemas.BifrostContext, virtualKeyValue string, provider schemas.ModelProvider, model string, requestType schemas.RequestType, skipRateLimits bool) *EvaluationResult {
	// 1. Validate virtual key exists and is active
	vk, exists := r.store.GetVirtualKey(ctx, virtualKeyValue)
	if !exists {
		return &EvaluationResult{
			Decision: DecisionVirtualKeyNotFound,
			Reason:   "Virtual key not found",
		}
	}
	// Set virtual key id and name in context
	ctx.SetValue(schemas.BifrostContextKeyGovernanceVirtualKeyID, vk.ID)
	ctx.SetValue(schemas.BifrostContextKeyGovernanceVirtualKeyName, vk.Name)
	stampVirtualKeyOrgContext(ctx, vk)
	if !vk.IsActiveValue() {
		return &EvaluationResult{
			Decision: DecisionVirtualKeyBlocked,
			Reason:   "Virtual key is inactive",
		}
	}
	// A guardrail's own model call uses the provider and model the policy author chose. The
	// caller's provider and model rules decide what the caller may request, not which model
	// protects them, so they are skipped for that call. The key must still be active, within
	// its budgets and rate limits, and use its own provider keys, and the spend lands on it.
	skipCallerAccessRules := schemas.IsGuardrailInternalCall(ctx)
	// 2a. Check provider access policy (org → org-unit → user → VK)
	var scopedPolicies scopedAccessPolicies
	if requestType != schemas.MCPToolExecutionRequest && !skipCallerAccessRules {
		scopedPolicies = r.resolveScopedAccess(ctx, vk)
		if allowed, reason := isProviderAllowedByAccessPolicy(vk, provider, scopedPolicies.orgUnitProviderPolicy, scopedPolicies.userProviderPolicy); !allowed {
			return &EvaluationResult{
				Decision:   DecisionProviderBlocked,
				Reason:     reason,
				VirtualKey: vk,
			}
		}
	}
	// 2b. Check provider filtering (legacy provider config check)
	if requestType != schemas.MCPToolExecutionRequest && !skipCallerAccessRules && !r.isProviderAllowed(vk, provider) {
		return &EvaluationResult{
			Decision:   DecisionProviderBlocked,
			Reason:     fmt.Sprintf("Provider '%s' is not allowed for this virtual key", provider),
			VirtualKey: vk,
		}
	}
	// 3. Check model filtering. The reason names the layer that denied the model
	// (organization, organizational unit, user, or virtual key).
	if !skipCallerAccessRules && r.isModelRequired(requestType) {
		if denialScope, reason := r.modelDenial(vk, provider, model, scopedPolicies.orgUnitModelConfigs, scopedPolicies.userModelConfigs); denialScope != ModelDenialScopeNone {
			return &EvaluationResult{
				Decision:         DecisionModelBlocked,
				Reason:           reason,
				ModelDenialScope: denialScope,
				VirtualKey:       vk,
			}
		}
	}

	evaluationRequest := &EvaluationRequest{
		VirtualKey: virtualKeyValue,
		Provider:   provider,
		Model:      model,
	}

	// 4. Check rate limits hierarchy (VK level)
	if !skipRateLimits {
		if rateLimitResult := r.checkRateLimitHierarchy(ctx, vk, evaluationRequest); rateLimitResult != nil {
			return rateLimitResult
		}
	}

	// Find the provider config that matches the request's provider and apply key filtering.
	// A model allow/block row does not name keys. Only an explicit key list narrows which
	// provider keys may be used; an empty list leaves every key for that provider available.
	for _, pc := range vk.AllowedModelConfigs {
		if schemas.ModelProvider(pc.Provider) == provider {
			if !pc.AllowAllKeys && len(pc.Keys) > 0 {
				includeOnlyKeys := make([]string, 0, len(pc.Keys))
				for _, dbKey := range pc.Keys {
					includeOnlyKeys = append(includeOnlyKeys, dbKey.KeyID)
				}
				ctx.SetValue(schemas.BifrostContextKeyGovernanceIncludeOnlyKeys, includeOnlyKeys)
			}
			break
		}
	}

	// All checks passed
	return &EvaluationResult{
		Decision:   DecisionAllow,
		Reason:     "Request allowed by governance policy",
		VirtualKey: vk,
	}
}

// isProviderAndModelAccessible reports whether the VK may call provider/model under
// the same identity checks EvaluateVirtualKeyRequest applies (provider access policy,
// provider allowlist, and org+VK model allow/block). Budgets and rate limits are not
// considered — callers that need spend gates use the dedicated helper methods.
func (r *BudgetResolver) isProviderAndModelAccessible(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string) bool {
	return r.isProviderAndModelAccessibleForContext(context.Background(), vk, provider, model)
}

func (r *BudgetResolver) isProviderAndModelAccessibleForContext(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string) bool {
	if r == nil || vk == nil {
		return false
	}
	scopedPolicies := r.resolveScopedAccess(ctx, vk)
	if allowed, _ := isProviderAllowedByAccessPolicy(vk, provider, scopedPolicies.orgUnitProviderPolicy, scopedPolicies.userProviderPolicy); !allowed {
		return false
	}
	if !r.isProviderAllowed(vk, provider) {
		return false
	}
	return r.isModelAllowedWithScopedConfigs(vk, provider, model, scopedPolicies.orgUnitModelConfigs, scopedPolicies.userModelConfigs)
}

// isModelAllowed checks if the requested model is allowed for this VK.
// Enforcement is layered: org-level configs are checked first, then VK-level configs.
// Within each layer blacklisted models win over allowed models (blacklist-wins semantics).
//
// Layer 1 — Org-level (OrgAllowedModelConfigs, populated from the scope org and its ancestors):
//   - Each ancestor that configured this provider must allow the model (allowlists intersect).
//   - A blacklist on any ancestor blocks the model.
//   - An ancestor with no rule for this provider does not widen or deny it.
//
// Layer 2 — VK-level (AllowedModelConfigs):
//   - Same blacklist-wins, then allowlist logic as before.
//   - Empty VK configs means no VK-level restriction (allow all from this layer).
func (r *BudgetResolver) isModelAllowed(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string) bool {
	return r.isModelAllowedWithScopedConfigs(vk, provider, model, nil, nil)
}

func (r *BudgetResolver) isModelAllowedWithScopedConfigs(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string, orgUnitConfigs []configstoreTables.TableAllowedModelConfig, userConfigs []configstoreTables.TableAllowedModelConfig) bool {
	denialScope, _ := r.modelDenial(vk, provider, model, orgUnitConfigs, userConfigs)
	return denialScope == ModelDenialScopeNone
}

// modelDenial returns ModelDenialScopeNone when the model is allowed. Otherwise it returns the
// layer that blocked it together with a log-friendly reason. A department or team rule is
// reported with that unit's name in the reason.
func (r *BudgetResolver) modelDenial(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string, orgUnitConfigs []configstoreTables.TableAllowedModelConfig, userConfigs []configstoreTables.TableAllowedModelConfig) (ModelDenialScope, string) {
	if vk == nil {
		return ModelDenialScopeUnknown, fmt.Sprintf("Model '%s' is not allowed", model)
	}
	if _, blocked := r.blockingScopeID(vk.OrgAllowedModelConfigs, provider, model, orgConfigScopeID); blocked {
		return ModelDenialScopeOrganization, fmt.Sprintf("Model '%s' is not allowed for this organization", model)
	}
	if scopeID, blocked := r.blockingScopeID(orgUnitConfigs, provider, model, orgUnitConfigScopeID); blocked {
		if name := r.orgUnitName(scopeID); name != "" {
			return ModelDenialScopeOrganizationalUnit, fmt.Sprintf("Model '%s' is not allowed for organizational unit '%s'", model, name)
		}
		return ModelDenialScopeOrganizationalUnit, fmt.Sprintf("Model '%s' is not allowed for this organizational unit", model)
	}
	if !r.isModelAllowedByUserConfigs(userConfigs, provider, model) {
		return ModelDenialScopeUser, fmt.Sprintf("Model '%s' is not allowed for this user", model)
	}
	if !r.isModelAllowedByVirtualKey(vk, provider, model) {
		return ModelDenialScopeVirtualKey, fmt.Sprintf("Model '%s' is not allowed for this virtual key", model)
	}
	return ModelDenialScopeNone, ""
}

func (r *BudgetResolver) orgUnitName(orgUnitID string) string {
	namer, ok := r.store.(interface {
		OrgUnitName(string) string
	})
	if !ok {
		return ""
	}
	return strings.TrimSpace(namer.OrgUnitName(orgUnitID))
}

func (r *BudgetResolver) isModelAllowedByVirtualKey(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, model string) bool {
	// Empty VK configs means no VK-level restriction.
	if vk == nil || len(vk.AllowedModelConfigs) == 0 {
		return true
	}
	hasProviderConfig := false
	for _, pc := range vk.AllowedModelConfigs {
		if pc.Provider != string(provider) {
			continue
		}
		hasProviderConfig = true
		if isModelBlockedByList(pc.BlacklistedModels, model) {
			return false
		}
	}
	if !hasProviderConfig {
		return true
	}
	for _, pc := range vk.AllowedModelConfigs {
		if pc.Provider == string(provider) && r.isModelInAllowedList(provider, model, pc.AllowedModels) {
			return true
		}
	}
	return false
}

func orgConfigScopeID(config configstoreTables.TableAllowedModelConfig) string {
	if config.ScopeOrgID == nil || strings.TrimSpace(*config.ScopeOrgID) == "" {
		// Configs attached without an org id still restrict this layer as one policy.
		return "_"
	}
	return strings.TrimSpace(*config.ScopeOrgID)
}

func orgUnitConfigScopeID(config configstoreTables.TableAllowedModelConfig) string {
	if config.ScopeOrgUnitID == nil {
		return ""
	}
	return strings.TrimSpace(*config.ScopeOrgUnitID)
}

func (r *BudgetResolver) isModelAllowedByOrgConfigs(configs []configstoreTables.TableAllowedModelConfig, provider schemas.ModelProvider, model string) bool {
	_, blocked := r.blockingScopeID(configs, provider, model, orgConfigScopeID)
	return !blocked
}

func (r *BudgetResolver) isModelAllowedByOrgUnitConfigs(configs []configstoreTables.TableAllowedModelConfig, provider schemas.ModelProvider, model string) bool {
	_, blocked := r.blockingScopeID(configs, provider, model, orgUnitConfigScopeID)
	return !blocked
}

// blockingScopeID reports the first scope, in config order, whose rule for this provider
// denies the model. An empty id means the model is allowed by every scope in the list.
func (r *BudgetResolver) blockingScopeID(configs []configstoreTables.TableAllowedModelConfig, provider schemas.ModelProvider, model string, scopeID func(configstoreTables.TableAllowedModelConfig) string) (string, bool) {
	if len(configs) == 0 {
		return "", false
	}

	byScope := make(map[string][]configstoreTables.TableAllowedModelConfig)
	order := make([]string, 0)
	for _, config := range configs {
		id := scopeID(config)
		if id == "" {
			continue
		}
		if _, seen := byScope[id]; !seen {
			order = append(order, id)
		}
		byScope[id] = append(byScope[id], config)
	}

	for _, id := range order {
		scopeConfigs := byScope[id]
		hasProviderConfig := false
		denied := false
		for _, config := range scopeConfigs {
			if config.Provider != string(provider) {
				continue
			}
			hasProviderConfig = true
			if isModelBlockedByList(config.BlacklistedModels, model) {
				denied = true
				break
			}
		}
		if !hasProviderConfig {
			continue
		}
		if denied {
			return id, true
		}

		allowed := false
		for _, config := range scopeConfigs {
			if config.Provider == string(provider) && r.isModelInAllowedList(provider, model, config.AllowedModels) {
				allowed = true
				break
			}
		}
		if !allowed {
			return id, true
		}
	}
	return "", false
}

func (r *BudgetResolver) isModelInAllowedList(provider schemas.ModelProvider, model string, allowedModels schemas.WhiteList) bool {
	// ["*"] is a policy wildcard: the request is already routed to this provider, so the
	// pricing catalog must not veto models it does not list (custom and self-hosted providers).
	if allowedModels.IsUnrestricted() {
		return true
	}
	if r.modelCatalog != nil && r.governanceInMemoryStore != nil {
		providerConfig, ok := r.governanceInMemoryStore.GetConfiguredProviders()[provider]
		if !ok {
			return r.modelCatalog.IsModelAllowedForProvider(provider, model, nil, allowedModels)
		}
		return r.modelCatalog.IsModelAllowedForProvider(provider, model, &providerConfig, allowedModels)
	}
	return allowedModels.IsAllowed(model)
}

func (r *BudgetResolver) resolveScopedAccess(ctx context.Context, vk *configstoreTables.TableVirtualKey) scopedAccessPolicies {
	var policies scopedAccessPolicies
	store, ok := r.store.(scopedAccessStore)
	if !ok || vk == nil {
		return policies
	}

	virtualKeyUserID := ""
	if vk.UserID != nil {
		virtualKeyUserID = strings.TrimSpace(*vk.UserID)
	}
	requestUserID, _ := ctx.Value(schemas.BifrostContextKeyUserID).(string)
	billingUserID, _ := ctx.Value(schemas.BifrostContextKeyBillingUserID).(string)

	orgUnitIDs := store.ResolveOrgUnitHierarchyIDs(virtualKeyUserID, requestUserID, billingUserID)
	if len(orgUnitIDs) > 0 {
		policies.orgUnitModelConfigs = store.GetOrgUnitAllowedModelConfigs(orgUnitIDs)
		policies.orgUnitProviderPolicy = store.GetOrgUnitProviderAccessPolicy(orgUnitIDs)
	}

	userID := store.ResolveGovernanceUserID(virtualKeyUserID, requestUserID, billingUserID)
	if userID != "" {
		policies.userModelConfigs = store.GetUserAllowedModelConfigs(userID)
		policies.userProviderPolicy = store.GetUserProviderAccessPolicy(userID)
	}
	return policies
}

func (r *BudgetResolver) isModelAllowedByUserConfigs(configs []configstoreTables.TableAllowedModelConfig, provider schemas.ModelProvider, model string) bool {
	if len(configs) == 0 {
		return true
	}

	hasProviderConfig := false
	for _, config := range configs {
		if config.Provider != string(provider) {
			continue
		}
		hasProviderConfig = true
		if isModelBlockedByList(config.BlacklistedModels, model) {
			return false
		}
	}
	if !hasProviderConfig {
		return true
	}

	for _, config := range configs {
		if config.Provider == string(provider) && r.isModelInAllowedList(provider, model, config.AllowedModels) {
			return true
		}
	}
	return false
}

// isProviderAllowed checks if the requested provider is allowed for this VK.
// Org-level configs restrict which providers are accessible, followed by VK-level configs.
// isProviderAllowedByAccessPolicy evaluates the provider access policy (the new
// governance_provider_access table) for a VK. It checks org-level first, then
// VK-level, with blacklist-wins semantics.
//
// Returns (true, "") when the provider is permitted, or (false, reason) when blocked.
func isProviderAllowedByAccessPolicy(vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, orgUnitPolicy *configstoreTables.ProviderAccessPolicyRT, userPolicy *configstoreTables.ProviderAccessPolicyRT) (bool, string) {
	providerName := string(provider)

	// Layer 1: org-level provider access policy
	if vk.OrgProviderAccessPolicy != nil && !vk.OrgProviderAccessPolicy.IsEmpty() {
		p := vk.OrgProviderAccessPolicy
		if p.BlacklistedProviders.IsBlocked(providerName) {
			return false, fmt.Sprintf("Provider '%s' is blocked by organization policy", provider)
		}
		if (p.HasAllowRestriction || len(p.AllowedProviders) > 0) && !p.AllowedProviders.IsAllowed(providerName) {
			return false, fmt.Sprintf("Provider '%s' is not in the organization allow list", provider)
		}
	}

	// Layer 2: org-unit-level provider access policy
	if orgUnitPolicy != nil && !orgUnitPolicy.IsEmpty() {
		if orgUnitPolicy.BlacklistedProviders.IsBlocked(providerName) {
			return false, fmt.Sprintf("Provider '%s' is blocked by organizational unit policy", provider)
		}
		if (orgUnitPolicy.HasAllowRestriction || len(orgUnitPolicy.AllowedProviders) > 0) && !orgUnitPolicy.AllowedProviders.IsAllowed(providerName) {
			return false, fmt.Sprintf("Provider '%s' is not in the organizational unit allow list", provider)
		}
	}

	// Layer 3: user-level provider access policy
	if userPolicy != nil && !userPolicy.IsEmpty() {
		if userPolicy.BlacklistedProviders.IsBlocked(providerName) {
			return false, fmt.Sprintf("Provider '%s' is blocked by user policy", provider)
		}
		if (userPolicy.HasAllowRestriction || len(userPolicy.AllowedProviders) > 0) && !userPolicy.AllowedProviders.IsAllowed(providerName) {
			return false, fmt.Sprintf("Provider '%s' is not in the user allow list", provider)
		}
	}

	// Layer 4: VK-level provider access policy
	if vk.ProviderAccessPolicy != nil && !vk.ProviderAccessPolicy.IsEmpty() {
		p := vk.ProviderAccessPolicy
		if p.BlacklistedProviders.IsBlocked(providerName) {
			return false, fmt.Sprintf("Provider '%s' is blocked for this virtual key", provider)
		}
		if (p.HasAllowRestriction || len(p.AllowedProviders) > 0) && !p.AllowedProviders.IsAllowed(providerName) {
			return false, fmt.Sprintf("Provider '%s' is not in the virtual key allow list", provider)
		}
	}

	return true, ""
}

func (r *BudgetResolver) isProviderAllowed(vk *configstoreTables.TableVirtualKey, _ schemas.ModelProvider) bool {
	// Model allow/block rows restrict models of the provider they name. They are not a
	// provider allowlist. Provider allow/block is evaluated by isProviderAllowedByAccessPolicy.
	return vk != nil
}

// checkRateLimitHierarchy checks provider-level rate limits first, then VK rate limits using flexible approach
func (r *BudgetResolver) checkRateLimitHierarchy(ctx context.Context, vk *configstoreTables.TableVirtualKey, request *EvaluationRequest) *EvaluationResult {
	if decision, err := r.store.CheckVirtualKeyRateLimit(ctx, vk, request, nil, nil); err != nil || isRateLimitViolation(decision) {
		// Check provider-level first (matching check order), then VK-level
		var rateLimitInfo *configstoreTables.TableRateLimit
		for _, pc := range vk.AllowedModelConfigs {
			if pc.Provider == string(request.Provider) && len(pc.RateLimits) > 0 {
				rateLimitInfo = &pc.RateLimits[0]
				break
			}
		}
		if rateLimitInfo == nil && len(vk.RateLimits) > 0 {
			rateLimitInfo = &vk.RateLimits[0]
		}
		return &EvaluationResult{
			Decision:      decision,
			Reason:        fmt.Sprintf("Rate limit check failed: %s", reasonFromErr(err, decision)),
			VirtualKey:    vk,
			RateLimitInfo: rateLimitInfo,
		}
	}

	return nil // No rate limit violations
}

// Helper methods for provider config validation (used by TransportInterceptor)

// isProviderBudgetViolated checks if a provider config's budget is violated
func (r *BudgetResolver) isProviderBudgetViolated(ctx context.Context, vk *configstoreTables.TableVirtualKey, config configstoreTables.TableAllowedModelConfig) bool {
	request := &EvaluationRequest{Provider: schemas.ModelProvider(config.Provider)}

	// 1. Check global provider-level budget first
	if _, err := r.store.CheckProviderBudget(ctx, request, nil); err != nil {
		r.logger.Debug(fmt.Sprintf("Global provider budget exceeded for provider %s: %s", config.Provider, err.Error()))
		return true
	}

	// 2. Check VK-level provider config budget
	if len(config.Budgets) == 0 {
		return false
	}
	if _, err := r.store.CheckVirtualKeyBudget(ctx, vk, request, nil); err != nil {
		r.logger.Debug(fmt.Sprintf("VK provider config budget exceeded for VK %s: %s", vk.ID, err.Error()))
		return true
	}
	return false
}

// isProviderRateLimitViolated checks if a provider config's rate limit is violated
func (r *BudgetResolver) isProviderRateLimitViolated(ctx context.Context, vk *configstoreTables.TableVirtualKey, config configstoreTables.TableAllowedModelConfig) bool {
	request := &EvaluationRequest{Provider: schemas.ModelProvider(config.Provider)}

	// 1. Check global provider-level rate limit first
	if decision, err := r.store.CheckProviderRateLimit(ctx, request, nil, nil); err != nil || isRateLimitViolation(decision) {
		r.logger.Debug(fmt.Sprintf("Global provider rate limit exceeded for provider %s", config.Provider))
		return true
	}

	// 2. Check VK-level provider config rate limit
	if len(config.RateLimits) == 0 {
		return false
	}
	decision, err := r.store.CheckVirtualKeyRateLimit(ctx, vk, request, nil, nil)
	if err != nil || isRateLimitViolation(decision) {
		r.logger.Debug(fmt.Sprintf("VK provider config rate limit exceeded for VK %s, provider %s", vk.ID, config.Provider))
		return true
	}
	return false
}

// isRateLimitViolation returns true if the decision indicates a rate limit violation
func isRateLimitViolation(decision Decision) bool {
	return decision == DecisionRateLimited || decision == DecisionTokenLimited || decision == DecisionRequestLimited
}

// isBudgetViolation returns true if the decision indicates a budget violation.
func isBudgetViolation(decision Decision) bool {
	return decision == DecisionBudgetExceeded
}

// reasonFromErr yields a non-nil-safe reason string. When the store returns a
// non-allow decision without an accompanying error, err.Error() would panic —
// fall back to a generic phrase that still names the decision.
func reasonFromErr(err error, decision Decision) string {
	if err != nil {
		return err.Error()
	}
	return fmt.Sprintf("policy violation (%s)", decision)
}
