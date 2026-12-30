// Package governance provides the in-memory cache store for fast governance data access
package governance

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/uuid"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/framework/routing"
	"gorm.io/gorm"
)

type EntityWiseBudgets map[string][]*configstoreTables.TableBudget
type EntityWiseRateLimits map[string][]*configstoreTables.TableRateLimit

// LocalGovernanceStore provides in-memory cache for governance data with fast, non-blocking access
type LocalGovernanceStore struct {
	// Core data maps using sync.Map for lock-free reads
	virtualKeys   sync.Map // string -> *VirtualKey (VK value -> VirtualKey with preloaded relationships)
	organizations sync.Map // string -> *Organization (org ID -> Organization for hierarchy walks)
	budgets       sync.Map // string -> *Budget (Budget ID -> Budget)
	budgetUsages  sync.Map // string -> *TableBudgetUsage (BudgetUsage ID -> row from budgetusage__m)
	accounts      sync.Map // string -> *TableAccount (Account ID -> row from account__m)
	wallets       sync.Map // string -> *TableWallet (Wallet ID -> row from wallet__m)

	// Alert thresholds are indexed by target id. Claims are a separate set: SyncBudgetUsageFromDatabase
	// replaces the budget row, so a flag stored on that struct would be wiped.
	alertMu                 sync.Mutex
	alertThresholdsByID     map[string]*configstoreTables.TableAlertThreshold
	alertThresholdsByTarget map[string][]*configstoreTables.TableAlertThreshold
	alertClaims             map[string]*alertClaim
	orgUnits                sync.Map // string -> *TableOrgUnit (OrgUnit ID -> row from orgunit__m)
	userOrgUnits            sync.Map // string -> *TableUserOrgUnit (User ID -> org_unit_id mapping)
	rateLimits              sync.Map // string -> *RateLimit (RateLimit ID -> RateLimit)
	modelConfigs            sync.Map // string -> *ModelConfig (key: "modelName" or "modelName:provider" -> ModelConfig)
	configModels            sync.Map // string -> *TableModel (key: "providerName:modelName" -> ConfigModel pricing)
	providers               sync.Map // string -> *Provider (Provider name -> Provider with preloaded relationships)
	routingRules            sync.Map // string -> []*TableRoutingRule (key: "scope:scopeID" -> rules, scopeID="" for global)

	// modelCards indexes published catalog listings by "provider/model" and "model".
	modelCards atomic.Pointer[map[string]*modelCard]

	// redisVersion is the MPilot governance version last applied from Redis
	// (0 when the store was loaded from Postgres only).
	redisVersion atomic.Int64

	// redisBalances is true while MPilot keeps this tenant's wallet balances and budget spend in
	// Redis. Spend and balances then come from the Redis envelopes, Postgres is never read for
	// them, and spend resets are left to MPilot rating (which also writes the ledger).
	redisBalances atomic.Bool

	// spendMu serializes every write of BudgetUsage spend from the database
	// (full loads, Redis applies, and the periodic spend refresh) so an older
	// full read can never overwrite newer spend. spendWatermark is the start
	// time of the last successful spend read; zero means "do a full read next".
	spendMu        sync.Mutex
	spendWatermark time.Time

	// Last DB usages for budgets and rate limits
	LastDBUsagesBudgetsMu            sync.RWMutex       // Last DB usages for budgets
	LastDBUsagesRateLimitsRequestsMu sync.RWMutex       // Mutex for last DB usages for rate limits requests
	LastDBUsagesRateLimitsTokensMu   sync.RWMutex       // Mutex for last DB usages for rate limits tokens
	LastDBUsagesBudgets              map[string]float64 // Map for last DB usages for budgets
	LastDBUsagesRequestsRateLimits   map[string]int64   // Map for last DB usages for rate limits requests
	LastDBUsagesTokensRateLimits     map[string]int64   // Map for last DB usages for rate limits tokens

	// CEL caching layer for routing rules
	compiledRoutingPrograms sync.Map // string -> cel.Program (key: ruleID -> compiled CEL program)
	routingCELEnv           *cel.Env // Singleton CEL environment reused for all compilations

	// Config store for refresh operations
	configStore configstore.ConfigStore

	// Model catalog for cross-provider model matching (optional)
	modelCatalog *modelcatalog.ModelCatalog

	// Logger
	logger schemas.Logger

	// Incremental DB refresh watermark (UTC). Zero until the first full load completes.
	refreshMu     sync.Mutex
	lastRefreshAt time.Time

	// Org-level allowed model configs indexed by scope_org_id for VK attachment.
	orgConfigsMu      sync.RWMutex
	orgConfigsByOrgID map[string][]configstoreTables.TableAllowedModelConfig

	// Org-level provider access rows indexed by scope_org_id for VK attachment.
	orgProviderAccessMu      sync.RWMutex
	orgProviderAccessByOrgID map[string][]configstoreTables.TableProviderAccess

	// Org-unit-level model and provider policies indexed by scope_org_unit_id.
	orgUnitConfigsMu                 sync.RWMutex
	orgUnitConfigsByOrgUnitID        map[string][]configstoreTables.TableAllowedModelConfig
	orgUnitProviderAccessMu          sync.RWMutex
	orgUnitProviderAccessByOrgUnitID map[string][]configstoreTables.TableProviderAccess

	// User-level model and provider policies indexed by scope_user_id.
	userConfigsMu              sync.RWMutex
	userConfigsByUserID        map[string][]configstoreTables.TableAllowedModelConfig
	userProviderAccessMu       sync.RWMutex
	userProviderAccessByUserID map[string][]configstoreTables.TableProviderAccess

	// Billing accounts indexed by their customer organization. A well-formed tenant has at
	// most one account per organization; extra rows are kept so PreLLM can reject the
	// ambiguity instead of silently picking one.
	accountsMu              sync.RWMutex
	accountsByCustomerOrgID map[string][]*configstoreTables.TableAccount

	walletsMu          sync.RWMutex
	walletsByAccountID map[string][]*configstoreTables.TableWallet
}

type GovernanceData struct {
	VirtualKeys   map[string]*configstoreTables.TableVirtualKey   `json:"virtual_keys"`
	Organizations map[string]*configstoreTables.TableOrganization `json:"organizations"`
	Users         map[string]*UserGovernance                      `json:"users"` // User-level governance (enterprise-only)
	Budgets       map[string]*configstoreTables.TableBudget       `json:"budgets"`
	RateLimits    map[string]*configstoreTables.TableRateLimit    `json:"rate_limits"`
	RoutingRules  map[string]*configstoreTables.TableRoutingRule  `json:"routing_rules"`
	ModelConfigs  []*configstoreTables.TableModelConfig           `json:"model_configs"`
	Providers     []*configstoreTables.TableProvider              `json:"providers"`
}

// BusinessUnitGovernance holds in-memory budget and rate limit data for a business unit
type BusinessUnitGovernance struct {
	BudgetID    *string
	RateLimitID *string
}

// UserGovernance holds governance data for a user (enterprise-only)
type UserGovernance struct {
	BudgetID    *string `json:"budget_id,omitempty"`
	RateLimitID *string `json:"rate_limit_id,omitempty"`
}

// BudgetAndRateLimitStatus represents the current budget and rate limit usage state
// Exhaustion is determined by percent_used >= 100
type BudgetAndRateLimitStatus struct {
	BudgetPercentUsed           float64 `json:"budget_percent_used"`             // 0-100, >100 means exhausted
	RateLimitTokenPercentUsed   float64 `json:"rate_limit_token_percent_used"`   // 0-100, >100 means exhausted
	RateLimitRequestPercentUsed float64 `json:"rate_limit_request_percent_used"` // 0-100, >100 means exhausted

	// SoftLimitExceeded is true when at least one soft-limit budget or rate limit
	// has crossed its threshold. Unlike hard limits, soft limits never block requests
	// — use this flag in routing rules to redirect to a cheaper/fallback model.
	SoftLimitExceeded bool `json:"soft_limit_exceeded"`
}

// BudgetResetSnapshot pairs a post-reset budget with the pre-reset usage and
// period start so the ledger can record what was spent in the completed window.
type BudgetResetSnapshot struct {
	Budget        *configstoreTables.TableBudget // post-reset state (CurrentUsage=0, LastReset=new)
	PrevUsage     float64                        // current_usage before reset
	PrevLastReset time.Time                      // last_reset before reset (= period start)
}

// BudgetUsageResetSnapshot is the BudgetUsage equivalent of BudgetResetSnapshot: it carries the
// post-reset row plus the completed period's spend so budgetusage_ledger can record it.
type BudgetUsageResetSnapshot struct {
	Usage         *configstoreTables.TableBudgetUsage // post-reset state (CurrentUsage=0, LastReset=new)
	PrevUsage     float64                             // current_usage before reset
	PrevLastReset time.Time                           // period start of the window that just closed
}

// GovernanceStore defines the interface for governance data access and policy evaluation.
//
// Error semantics contract:
//   - CheckRateLimit and CheckBudget return a non-nil error to indicate a governance/policy
//     violation (not an infrastructure/operational failure).
//   - Callers must treat any non-nil error from these methods as an explicit denial/violation
//     decision rather than a retryable infrastructure error.
//   - This contract ensures consistent behavior across implementations (e.g., in-memory,
//     DB-backed) and prevents retry loops on policy violations.
type GovernanceStore interface {
	GetGovernanceData(ctx context.Context) *GovernanceData
	GetVirtualKey(ctx context.Context, vkValue string) (*configstoreTables.TableVirtualKey, bool)
	// Budget crud.
	// UpsertBudgetConfig preserves in-memory CurrentUsage/LastReset on replacement —
	// use it for every config publish (fresh load or admin edit) so a concurrent
	// BumpBudgetUsage increment is never clobbered.
	// SyncBudgetFromDatabase (on LocalGovernanceStore) applies DB CurrentUsage on
	// incremental refresh when AI infra deployment owns usage writes (MPilot/Rating).
	LoadBudget(ctx context.Context, budgetID string) *configstoreTables.TableBudget
	UpsertBudgetConfig(ctx context.Context, budgetID string, config *configstoreTables.TableBudget)
	DeleteBudget(ctx context.Context, budgetID string)
	// Rate limit crud. UpsertRateLimitConfig carries in-memory counter state
	// (token + request CurrentUsage/LastReset) forward across replacements —
	// same rationale as UpsertBudgetConfig.
	LoadRateLimit(ctx context.Context, rateLimitID string) *configstoreTables.TableRateLimit
	UpsertRateLimitConfig(ctx context.Context, rateLimitID string, config *configstoreTables.TableRateLimit)
	DeleteRateLimit(ctx context.Context, rateLimitID string)
	// Provider-level governance checks
	CheckProviderBudget(ctx context.Context, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckProviderRateLimit(ctx context.Context, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error)
	// Model-level governance checks
	CheckModelBudget(ctx context.Context, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckModelRateLimit(ctx context.Context, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error)
	// VK-level governance checks
	CheckVirtualKeyBudget(ctx context.Context, vk *configstoreTables.TableVirtualKey, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckVirtualKeyRateLimit(ctx context.Context, vk *configstoreTables.TableVirtualKey, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error)
	// In-memory usage updates (for VK-level)
	UpdateVirtualKeyBudgetUsageInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, cost float64) error
	UpdateVirtualKeyRateLimitUsageInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error
	// In-memory reset checks (return items that need DB sync)
	ResetExpiredRateLimitsInMemory(ctx context.Context) []*configstoreTables.TableRateLimit
	ResetExpiredBudgetsInMemory(ctx context.Context) []BudgetResetSnapshot
	ResetExpiredBudgetUsagesInMemory(ctx context.Context) []BudgetUsageResetSnapshot
	// DB sync for expired items
	ResetExpiredRateLimits(ctx context.Context, resetRateLimits []*configstoreTables.TableRateLimit) error
	ResetExpiredBudgets(ctx context.Context, snapshots []BudgetResetSnapshot) error
	ResetExpiredBudgetUsages(ctx context.Context, snapshots []BudgetUsageResetSnapshot) error
	// Provider and model-level usage updates (combined)
	UpdateProviderAndModelBudgetUsageInMemory(ctx context.Context, model string, provider schemas.ModelProvider, cost float64) error
	UpdateProviderAndModelRateLimitUsageInMemory(ctx context.Context, model string, provider schemas.ModelProvider, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error
	// CalculateBudgetCost computes dollar cost from config_models token pricing (0 when unknown).
	CalculateBudgetCost(provider schemas.ModelProvider, model string, promptTokens, completionTokens int) float64
	// GetModelCostPerToken returns the per-token input and output cost for a model (0 when unknown or unset).
	GetModelCostPerToken(provider schemas.ModelProvider, model string) (inputCost, outputCost float64)
	// Dump operations
	DumpRateLimits(ctx context.Context, tokenBaselines map[string]int64, requestBaselines map[string]int64) error
	DumpBudgets(ctx context.Context, baselines map[string]float64) error
	// In-memory CRUD operations
	CreateVirtualKeyInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey)
	UpdateVirtualKeyInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, budgetBaselines map[string]float64, rateLimitTokensBaselines map[string]int64, rateLimitRequestsBaselines map[string]int64)
	DeleteVirtualKeyInMemory(ctx context.Context, vkID string)
	// Org hierarchy governance checks (walks org → parent → … → root)
	CheckOrgHierarchyBudget(ctx context.Context, orgID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckOrgHierarchyRateLimit(ctx context.Context, orgID string, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error)
	// Billing-scope BudgetUsage checks (budgetusage__m service_id / provider_id / account_id /
	// user_id). These own every spend limit enforced in PreLLM. Account scopes are resolved from
	// the VK organization's account hierarchy (not from the request body). accountIDs is that
	// hierarchy (see BillingAccountIDs): a budget with a scoped_account_id outside it is ignored.
	BillingAccountIDs(orgID string) []string
	CheckServiceBudgetUsage(ctx context.Context, serviceID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckProviderBudgetUsage(ctx context.Context, providerID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckAccountBudgetUsage(ctx context.Context, accountID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckAccountHierarchyBudgetUsage(ctx context.Context, orgID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckPrepaidWallet(ctx context.Context, orgID string, serviceID string) (Decision, error)
	// ResolvePrepaidWallet returns the leaf billing account of orgID and the wallet rating debits for
	// serviceID. prepaid is false, with no ids, when the account is postpaid and rating debits no wallet.
	ResolvePrepaidWallet(orgID string, serviceID string) (accountID, walletID string, prepaid bool, err error)
	// CheckLeafAccountExternalID rejects when the org has no billing account, the leaf
	// account cannot be loaded, or that account has no external_id. Multiple accounts
	// return DecisionAccountAmbiguous.
	CheckLeafAccountExternalID(orgID string) (Decision, error)
	CheckOrgUnitHierarchyBudgetUsage(ctx context.Context, userIDs []string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckContractBudgetUsage(ctx context.Context, contractID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	// User governance in-memory operations (enterprise-only, but interface defined here for compatibility)
	GetUserGovernance(ctx context.Context, userID string) (*UserGovernance, bool)
	CreateUserGovernanceInMemory(ctx context.Context, userID string, budget *configstoreTables.TableBudget, rateLimit *configstoreTables.TableRateLimit)
	UpdateUserGovernanceInMemory(ctx context.Context, userID string, budget *configstoreTables.TableBudget, rateLimit *configstoreTables.TableRateLimit)
	DeleteUserGovernanceInMemory(ctx context.Context, userID string)
	// User-level governance checks (enterprise-only rate limits; BudgetUsage for the user scope)
	CheckUserBudgetUsage(ctx context.Context, userID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error)
	CheckUserRateLimit(ctx context.Context, userID string, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error)
	UpdateUserBudgetUsageInMemory(ctx context.Context, userID string, cost float64) error
	UpdateUserRateLimitUsageInMemory(ctx context.Context, userID string, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error
	// Model config in-memory operations
	UpdateModelConfigInMemory(ctx context.Context, mc *configstoreTables.TableModelConfig) *configstoreTables.TableModelConfig
	DeleteModelConfigInMemory(ctx context.Context, mcID string)
	// Provider in-memory operations
	UpdateProviderInMemory(ctx context.Context, provider *configstoreTables.TableProvider) *configstoreTables.TableProvider
	DeleteProviderInMemory(ctx context.Context, providerName string)
	// Routing Rules CEL caching
	GetRoutingProgram(ctx context.Context, rule *configstoreTables.TableRoutingRule) (cel.Program, error)
	// Budget and rate limit status queries for routing with baseline support
	GetBudgetAndRateLimitStatus(ctx context.Context, model string, provider schemas.ModelProvider, vk *configstoreTables.TableVirtualKey, budgetBaselines map[string]float64, tokenBaselines map[string]int64, requestBaselines map[string]int64) *BudgetAndRateLimitStatus
	// Routing Rules CRUD
	HasRoutingRules(ctx context.Context) bool
	GetAllRoutingRules(ctx context.Context) []*configstoreTables.TableRoutingRule
	GetScopedRoutingRules(ctx context.Context, scope string, scopeID string) []*configstoreTables.TableRoutingRule
	UpdateRoutingRuleInMemory(ctx context.Context, rule *configstoreTables.TableRoutingRule) error
	DeleteRoutingRuleInMemory(ctx context.Context, id string) error
	// CollectApplicableGovernanceIDs returns the budget and rate-limit IDs that
	// govern a request for the given virtual key, provider, and model. The
	// returned IDs are attached to log entries so that ghost-node usage
	// reconciliation can attribute cost and tokens to the correct governance
	// entities.
	CollectApplicableGovernanceIDs(ctx context.Context, virtualKey string, provider schemas.ModelProvider, model string) (budgetIDs []string, rateLimitIDs []string)
	CollectOrgAncestorIDs(orgID string) []string
	// ResolveOrgUnitHierarchyIDs returns the leaf org unit for the first user that has one,
	// then each ancestor up to the root (leaf-first).
	ResolveOrgUnitHierarchyIDs(userIDs ...string) []string
	// ResolveConfigProviderID maps a runtime provider key to config_providers.id.
	ResolveConfigProviderID(provider schemas.ModelProvider) string
	// ResolveConfigModelID maps provider + model name to config_models.id.
	ResolveConfigModelID(provider schemas.ModelProvider, model string) string
	// ResolveConfigModelServiceID maps provider + model name to config_models.service_id.
	ResolveConfigModelServiceID(provider schemas.ModelProvider, model string) string
	// ConfigModelNamesForProvider returns active (non-deleted) config_models names for a provider.
	ConfigModelNamesForProvider(provider string) []string
	// AllConfigModelEntries returns every active config_models provider/name pair.
	AllConfigModelEntries() []ConfigModelEntry
	// ResolveLeafAccountExternalID returns the leaf billing account's external_id for orgID.
	// Empty when the org has no unique account, or the leaf account has no external_id.
	ResolveLeafAccountExternalID(orgID string) string
	// ResolveLeafOrgUnitID returns the first org_unit_id found for the given users
	// (virtual-key user first, then request users). Empty when none of the users have an org unit.
	ResolveLeafOrgUnitID(userIDs ...string) string
}

// NewLocalGovernanceStore creates a new in-memory governance store
// The modelCatalog parameter is optional (can be nil) and enables cross-provider model matching
// for governance lookups (e.g., "openai/gpt-4o" matching config for "gpt-4o").
func NewLocalGovernanceStore(ctx context.Context, logger schemas.Logger, configStore configstore.ConfigStore, governanceConfig *configstore.GovernanceConfig, modelCatalog *modelcatalog.ModelCatalog) (*LocalGovernanceStore, error) {
	// Create singleton CEL environment once for all routing rule compilations
	env, err := createCELEnvironment()
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}

	store := &LocalGovernanceStore{
		configStore:                    configStore,
		logger:                         logger,
		routingCELEnv:                  env,
		modelCatalog:                   modelCatalog,
		LastDBUsagesBudgets:            make(map[string]float64),
		LastDBUsagesRequestsRateLimits: make(map[string]int64),
		LastDBUsagesTokensRateLimits:   make(map[string]int64),
		alertThresholdsByID:            make(map[string]*configstoreTables.TableAlertThreshold),
		alertThresholdsByTarget:        make(map[string][]*configstoreTables.TableAlertThreshold),
		alertClaims:                    make(map[string]*alertClaim),
	}

	if configStore != nil {
		// Load initial data from database
		if err := store.loadFromDatabase(ctx); err != nil {
			return nil, fmt.Errorf("failed to load initial data: %w", err)
		}
	} else {
		if err := store.loadFromConfigMemory(ctx, governanceConfig); err != nil {
			return nil, fmt.Errorf("failed to load governance data from config memory: %w", err)
		}
	}

	store.logger.Info("governance store initialized successfully")
	return store, nil
}

// newEmptyLocalGovernanceStore is used when a complete tenant snapshot is
// already available from Redis. It avoids an otherwise unnecessary full tenant
// database load during a Gateway cold start.
func newEmptyLocalGovernanceStore(logger schemas.Logger, configStore configstore.ConfigStore, modelCatalog *modelcatalog.ModelCatalog) (*LocalGovernanceStore, error) {
	env, err := createCELEnvironment()
	if err != nil {
		return nil, fmt.Errorf("failed to create CEL environment: %w", err)
	}
	return &LocalGovernanceStore{
		configStore:                    configStore,
		logger:                         logger,
		routingCELEnv:                  env,
		modelCatalog:                   modelCatalog,
		LastDBUsagesBudgets:            make(map[string]float64),
		LastDBUsagesRequestsRateLimits: make(map[string]int64),
		LastDBUsagesTokensRateLimits:   make(map[string]int64),
		alertThresholdsByID:            make(map[string]*configstoreTables.TableAlertThreshold),
		alertThresholdsByTarget:        make(map[string][]*configstoreTables.TableAlertThreshold),
		alertClaims:                    make(map[string]*alertClaim),
	}, nil
}

// governanceSupplementalRows is the governance state MPilot does not publish to
// Redis. It still lives only in the tenant database, so it is loaded alongside
// every Redis snapshot instead of being wiped by it.
type governanceSupplementalRows struct {
	userOrgUnits               []configstoreTables.TableUserOrgUnit
	orgAllowedModelConfigs     []configstoreTables.TableAllowedModelConfig
	orgProviderAccess          []configstoreTables.TableProviderAccess
	orgUnitAllowedModelConfigs []configstoreTables.TableAllowedModelConfig
	orgUnitProviderAccess      []configstoreTables.TableProviderAccess
	userAllowedModelConfigs    []configstoreTables.TableAllowedModelConfig
	userProviderAccess         []configstoreTables.TableProviderAccess
	alertThresholds            []configstoreTables.TableAlertThreshold
	alertNotifications         []configstoreTables.TableAlertNotification
	// budgetUsages comes from the database, not Redis: MPilot Rating writes
	// spend to Postgres, and the Redis copy may lag behind it.
	budgetUsages []configstoreTables.TableBudgetUsage
	// readStartedAt is when the database reads began; it becomes the spend watermark.
	readStartedAt time.Time
	loaded        bool
}

// loadSupplementalFromDatabase reads the rows a Redis snapshot does not carry.
// It returns an empty, not-loaded set when the store has no database.
func (gs *LocalGovernanceStore) loadSupplementalFromDatabase(ctx context.Context) (*governanceSupplementalRows, error) {
	return gs.loadSupplementalFromDatabaseFor(ctx, false)
}

// loadSupplementalFromDatabaseFor is loadSupplementalFromDatabase that can leave out budget usages,
// which a tenant on Redis balances takes from the Redis snapshot instead of Postgres.
func (gs *LocalGovernanceStore) loadSupplementalFromDatabaseFor(ctx context.Context, liveBalances bool) (*governanceSupplementalRows, error) {
	rows := &governanceSupplementalRows{}
	if gs.configStore == nil {
		return rows, nil
	}
	rows.readStartedAt = time.Now().UTC()
	var err error
	if !liveBalances {
		if rows.budgetUsages, err = gs.configStore.GetBudgetUsages(ctx); err != nil {
			return nil, fmt.Errorf("failed to load budget usages: %w", err)
		}
	}
	if rows.userOrgUnits, err = gs.configStore.GetUserOrgUnits(ctx); err != nil {
		return nil, fmt.Errorf("failed to load user org units: %w", err)
	}
	if rows.orgAllowedModelConfigs, err = gs.configStore.GetOrgAllowedModelConfigs(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load org allowed model configs: %w", err)
	}
	if rows.orgProviderAccess, err = gs.configStore.GetOrgProviderAccess(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load org provider access: %w", err)
	}
	if rows.orgUnitAllowedModelConfigs, err = gs.configStore.GetOrgUnitAllowedModelConfigs(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load org-unit allowed model configs: %w", err)
	}
	if rows.orgUnitProviderAccess, err = gs.configStore.GetOrgUnitProviderAccess(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load org-unit provider access: %w", err)
	}
	if rows.userAllowedModelConfigs, err = gs.configStore.GetUserAllowedModelConfigs(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load user allowed model configs: %w", err)
	}
	if rows.userProviderAccess, err = gs.configStore.GetUserProviderAccess(ctx, nil); err != nil {
		return nil, fmt.Errorf("failed to load user provider access: %w", err)
	}
	if rows.alertThresholds, err = gs.configStore.GetAlertThresholds(ctx); err != nil {
		return nil, fmt.Errorf("failed to load alert thresholds: %w", err)
	}
	if rows.alertNotifications, err = gs.configStore.GetAlertNotifications(ctx); err != nil {
		return nil, fmt.Errorf("failed to load alert notifications: %w", err)
	}
	rows.loaded = true
	return rows, nil
}

// RefreshFromDatabase reloads governance entities from the backing config store.
// After the initial full load, only rows with updated_at within the refresh window
// are fetched and merged into the in-memory maps.
// Budget and BudgetUsage rows are spend state owned by MPilot Rating, so DB values are
// always applied on refresh. Rate-limit counters are tracked locally and preserved in
// memory; callers should DumpRateLimits before refreshing when rate-limit tracking is active.
func (gs *LocalGovernanceStore) RefreshFromDatabase(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}

	refreshStartedAt := time.Now().UTC()
	gs.refreshMu.Lock()
	since := gs.lastRefreshAt
	gs.refreshMu.Unlock()

	if since.IsZero() {
		if err := gs.loadFromDatabase(ctx); err != nil {
			return err
		}
		gs.refreshMu.Lock()
		gs.lastRefreshAt = refreshStartedAt
		gs.refreshMu.Unlock()
		return nil
	}

	gs.loadModelCards(ctx)

	watermark := configstore.NormalizeRefreshSince(since).Add(-configstore.RefreshOverlap)
	delta, err := gs.configStore.GetGovernanceRefreshDelta(ctx, watermark)
	if err != nil {
		return err
	}
	if delta.IsEmpty() {
		gs.refreshMu.Lock()
		gs.lastRefreshAt = refreshStartedAt
		gs.refreshMu.Unlock()
		return nil
	}

	gs.applyGovernanceRefreshDelta(ctx, delta)

	gs.refreshMu.Lock()
	gs.lastRefreshAt = refreshStartedAt
	gs.refreshMu.Unlock()
	return nil
}

// ReplaceFromRedisSnapshot publishes a Redis view by rebuilding the same
// indexes used by the database bootstrap path. Readers never observe a missing
// entry for a key present in both the old and new view (see
// rebuildInMemoryStructures). Rate-limit counters are owned by this process's
// tracker, so the in-memory values are carried over rather than taken from
// Redis. supplemental carries the database-only rows; when it was not loaded
// (no database), the current indexes for those rows are kept.
// The snapshot must be exclusively owned by the caller: the store keeps
// pointers into its slices.
func (gs *LocalGovernanceStore) ReplaceFromRedisSnapshot(ctx context.Context, snapshot *redisGovernanceSnapshot, supplemental *governanceSupplementalRows) {
	if snapshot == nil {
		return
	}
	if supplemental == nil || !supplemental.loaded {
		supplemental = gs.currentSupplementalRows()
	}
	budgetUsages := snapshot.BudgetUsages
	if supplemental.loaded && !snapshot.LiveBalances {
		budgetUsages = supplemental.budgetUsages
	}
	gs.redisBalances.Store(snapshot.LiveBalances)
	gs.spendMu.Lock()
	defer gs.spendMu.Unlock()
	gs.rebuildInMemoryStructures(
		ctx,
		snapshot.Organizations,
		snapshot.VirtualKeys,
		snapshot.Budgets,
		budgetUsages,
		snapshot.Accounts,
		snapshot.Wallets,
		snapshot.OrgUnits,
		supplemental.userOrgUnits,
		snapshot.RateLimits,
		snapshot.ModelConfigs,
		snapshot.Providers,
		snapshot.ConfigModels,
		snapshot.RoutingRules,
		supplemental.orgAllowedModelConfigs,
		supplemental.orgProviderAccess,
		supplemental.orgUnitAllowedModelConfigs,
		supplemental.orgUnitProviderAccess,
		supplemental.userAllowedModelConfigs,
		supplemental.userProviderAccess,
		true, // rate-limit counters are owned by this process, not Redis
	)
	if supplemental.loaded {
		gs.replaceAlertCache(supplemental.alertThresholds, supplemental.alertNotifications)
		gs.loadModelCards(ctx)
		gs.spendWatermark = supplemental.readStartedAt
		if snapshot.LiveBalances {
			// Spend is never read from Postgres for this tenant; if it falls back to Postgres
			// balances later, the first spend refresh must be a full read.
			gs.spendWatermark = time.Time{}
		}
	} else {
		// Spend came from Redis and may be stale: the next spend refresh
		// does a full database read.
		gs.spendWatermark = time.Time{}
	}
	gs.redisVersion.Store(snapshot.Version)
	gs.refreshMu.Lock()
	gs.lastRefreshAt = time.Now().UTC()
	gs.refreshMu.Unlock()
}

// storeRateLimitKeepingCounters publishes rl with the usage counters of the
// entry it replaces. The copy and the swap are one compare-and-swap, the same
// contract BumpRateLimitUsage uses, so an increment that lands while a Redis
// rebuild is running is carried over instead of being overwritten.
// rl must not be visible to other goroutines yet.
func (gs *LocalGovernanceStore) storeRateLimitKeepingCounters(rl *configstoreTables.TableRateLimit) {
	for {
		raw, exists := gs.rateLimits.Load(rl.ID)
		if !exists {
			if _, loaded := gs.rateLimits.LoadOrStore(rl.ID, rl); !loaded {
				return
			}
			continue
		}
		current, ok := raw.(*configstoreTables.TableRateLimit)
		if !ok || current == nil {
			if gs.rateLimits.CompareAndSwap(rl.ID, raw, rl) {
				return
			}
			continue
		}
		rl.TokenCurrentUsage = current.TokenCurrentUsage
		rl.RequestCurrentUsage = current.RequestCurrentUsage
		rl.TokenLastReset = current.TokenLastReset
		rl.RequestLastReset = current.RequestLastReset
		if gs.rateLimits.CompareAndSwap(rl.ID, raw, rl) {
			return
		}
	}
}

// RedisVersion reports the MPilot governance version last applied from Redis.
func (gs *LocalGovernanceStore) RedisVersion() int64 {
	return gs.redisVersion.Load()
}

// currentSupplementalRows reconstructs the database-only rows from the current
// indexes, so a rebuild without database access keeps them unchanged.
func (gs *LocalGovernanceStore) currentSupplementalRows() *governanceSupplementalRows {
	rows := &governanceSupplementalRows{}
	gs.userOrgUnits.Range(func(_, value any) bool {
		if mapping, ok := value.(*configstoreTables.TableUserOrgUnit); ok && mapping != nil {
			rows.userOrgUnits = append(rows.userOrgUnits, *mapping)
		}
		return true
	})
	gs.orgConfigsMu.RLock()
	for _, configs := range gs.orgConfigsByOrgID {
		rows.orgAllowedModelConfigs = append(rows.orgAllowedModelConfigs, configs...)
	}
	gs.orgConfigsMu.RUnlock()
	gs.orgProviderAccessMu.RLock()
	for _, access := range gs.orgProviderAccessByOrgID {
		rows.orgProviderAccess = append(rows.orgProviderAccess, access...)
	}
	gs.orgProviderAccessMu.RUnlock()
	gs.orgUnitConfigsMu.RLock()
	for _, configs := range gs.orgUnitConfigsByOrgUnitID {
		rows.orgUnitAllowedModelConfigs = append(rows.orgUnitAllowedModelConfigs, configs...)
	}
	gs.orgUnitConfigsMu.RUnlock()
	gs.orgUnitProviderAccessMu.RLock()
	for _, access := range gs.orgUnitProviderAccessByOrgUnitID {
		rows.orgUnitProviderAccess = append(rows.orgUnitProviderAccess, access...)
	}
	gs.orgUnitProviderAccessMu.RUnlock()
	gs.userConfigsMu.RLock()
	for _, configs := range gs.userConfigsByUserID {
		rows.userAllowedModelConfigs = append(rows.userAllowedModelConfigs, configs...)
	}
	gs.userConfigsMu.RUnlock()
	gs.userProviderAccessMu.RLock()
	for _, access := range gs.userProviderAccessByUserID {
		rows.userProviderAccess = append(rows.userProviderAccess, access...)
	}
	gs.userProviderAccessMu.RUnlock()
	return rows
}

// LoadBudget loads a budget by its ID from the local store.
func (gs *LocalGovernanceStore) LoadBudget(ctx context.Context, budgetID string) *configstoreTables.TableBudget {
	if budget, ok := gs.budgets.Load(budgetID); ok {
		if b, ok := budget.(*configstoreTables.TableBudget); ok {
			return b
		}
	}
	return nil
}

// UpsertBudgetConfig publishes a budget config under budgetID, preserving the
// in-memory CurrentUsage and LastReset from any prior snapshot so a concurrent
// BumpBudgetUsage or ResetBudgetAt is never clobbered by a config replacement.
// First-writes (no prior entry) are handled via sync.Map.LoadOrStore so
// simultaneous first-writers collapse to a single insertion and the late
// arrival re-enters the CAS loop against the winner's snapshot.
//
// Use SyncBudgetFromDatabase for incremental DB refresh when usage is owned
// by MPilot and must replace in-memory CurrentUsage/LastReset.
func (gs *LocalGovernanceStore) UpsertBudgetConfig(ctx context.Context, budgetID string, config *configstoreTables.TableBudget) {
	if config == nil {
		return
	}
	for {
		raw, exists := gs.budgets.Load(budgetID)
		if !exists {
			if _, loaded := gs.budgets.LoadOrStore(budgetID, config); !loaded {
				return
			}
			continue
		}
		old, ok := raw.(*configstoreTables.TableBudget)
		if !ok || old == nil {
			gs.budgets.Store(budgetID, config)
			return
		}
		merged := *config
		merged.CurrentUsage = old.CurrentUsage
		merged.LastReset = old.LastReset
		if gs.budgets.CompareAndSwap(budgetID, raw, &merged) {
			return
		}
	}
}

// SyncBudgetFromDatabase installs a budget from an incremental DB refresh, taking
// CurrentUsage and LastReset from the DB as authoritative: the gateway never bumps
// governance_budgets. Also refreshes LastDBUsagesBudgets so any residual
// DumpBudgets/gossip math stays consistent.
func (gs *LocalGovernanceStore) SyncBudgetFromDatabase(ctx context.Context, budgetID string, fromDB *configstoreTables.TableBudget) {
	if fromDB == nil {
		return
	}
	for {
		raw, exists := gs.budgets.Load(budgetID)
		if !exists {
			clone := *fromDB
			if _, loaded := gs.budgets.LoadOrStore(budgetID, &clone); !loaded {
				gs.SetBudgetDBBaseline(budgetID, fromDB.CurrentUsage)
				return
			}
			continue
		}
		old, ok := raw.(*configstoreTables.TableBudget)
		if !ok || old == nil {
			clone := *fromDB
			gs.budgets.Store(budgetID, &clone)
			gs.SetBudgetDBBaseline(budgetID, fromDB.CurrentUsage)
			return
		}
		merged := *fromDB
		if gs.budgets.CompareAndSwap(budgetID, raw, &merged) {
			gs.SetBudgetDBBaseline(budgetID, fromDB.CurrentUsage)
			return
		}
	}
}

// DeleteBudget deletes a budget from the local store.
func (gs *LocalGovernanceStore) DeleteBudget(ctx context.Context, budgetID string) {
	gs.budgets.Delete(budgetID)
	// Clean up LastDB baselines so the gossip delta doesn't carry stale entries.
	gs.LastDBUsagesBudgetsMu.Lock()
	delete(gs.LastDBUsagesBudgets, budgetID)
	gs.LastDBUsagesBudgetsMu.Unlock()
}

// SetBudgetDBBaseline records the DB-authoritative usage for a budget so that
// gossip delta calculations (CurrentUsage - LastDBUsage) start from the correct
// base. Must be called whenever a budget with non-zero usage is loaded into
// memory outside of the initial loadFromDatabase path (e.g., access-profile
// propagation that preserves usage under a new ID).
func (gs *LocalGovernanceStore) SetBudgetDBBaseline(budgetID string, currentUsage float64) {
	gs.LastDBUsagesBudgetsMu.Lock()
	gs.LastDBUsagesBudgets[budgetID] = currentUsage
	gs.LastDBUsagesBudgetsMu.Unlock()
}

// LoadRateLimit loads a rate limit by its ID from the local store.
func (gs *LocalGovernanceStore) LoadRateLimit(ctx context.Context, rateLimitID string) *configstoreTables.TableRateLimit {
	if rateLimit, ok := gs.rateLimits.Load(rateLimitID); ok {
		if rl, ok := rateLimit.(*configstoreTables.TableRateLimit); ok {
			return rl
		}
	}
	return nil
}

// UpsertRateLimitConfig publishes a rate-limit config under rateLimitID,
// preserving in-memory token and request counter state (TokenCurrentUsage /
// TokenLastReset / RequestCurrentUsage / RequestLastReset) from any prior
// snapshot. Same CAS-retry contract as UpsertBudgetConfig.
func (gs *LocalGovernanceStore) UpsertRateLimitConfig(ctx context.Context, rateLimitID string, config *configstoreTables.TableRateLimit) {
	if config == nil {
		return
	}
	for {
		raw, exists := gs.rateLimits.Load(rateLimitID)
		if !exists {
			if _, loaded := gs.rateLimits.LoadOrStore(rateLimitID, config); !loaded {
				return
			}
			continue
		}
		old, ok := raw.(*configstoreTables.TableRateLimit)
		if !ok || old == nil {
			gs.rateLimits.Store(rateLimitID, config)
			return
		}
		merged := *config
		merged.TokenCurrentUsage = old.TokenCurrentUsage
		merged.TokenLastReset = old.TokenLastReset
		merged.RequestCurrentUsage = old.RequestCurrentUsage
		merged.RequestLastReset = old.RequestLastReset
		if gs.rateLimits.CompareAndSwap(rateLimitID, raw, &merged) {
			return
		}
	}
}

// DeleteRateLimit deletes a rate limit from the local store.
func (gs *LocalGovernanceStore) DeleteRateLimit(ctx context.Context, rateLimitID string) {
	gs.rateLimits.Delete(rateLimitID)
	// Clean up LastDB baselines so the gossip delta doesn't carry stale entries.
	gs.LastDBUsagesRateLimitsTokensMu.Lock()
	delete(gs.LastDBUsagesTokensRateLimits, rateLimitID)
	gs.LastDBUsagesRateLimitsTokensMu.Unlock()
	gs.LastDBUsagesRateLimitsRequestsMu.Lock()
	delete(gs.LastDBUsagesRequestsRateLimits, rateLimitID)
	gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
}

// SetRateLimitDBBaseline records the DB-authoritative usage for a rate limit so
// that gossip delta calculations (TokenCurrentUsage - LastDBTokenUsage) start
// from the correct base. Must be called whenever a rate limit with non-zero
// usage is loaded into memory outside of the initial loadFromDatabase path
// (e.g., access-profile propagation that preserves usage under a new ID).
func (gs *LocalGovernanceStore) SetRateLimitDBBaseline(rateLimitID string, tokenUsage int64, requestUsage int64) {
	gs.LastDBUsagesRateLimitsTokensMu.Lock()
	gs.LastDBUsagesTokensRateLimits[rateLimitID] = tokenUsage
	gs.LastDBUsagesRateLimitsTokensMu.Unlock()
	gs.LastDBUsagesRateLimitsRequestsMu.Lock()
	gs.LastDBUsagesRequestsRateLimits[rateLimitID] = requestUsage
	gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
}

// BumpBudgetUsage atomically increments CurrentUsage on the budget identified
// by budgetID and, as a side effect, zeros CurrentUsage / advances LastReset
// when the rolling ResetDuration has elapsed. Uses sync.Map.CompareAndSwap so
// concurrent callers on the same budget never drop increments — a lost CAS
// retries against the winner's snapshot. No-op when the budget is absent.
//
// This is the serialisation point for every usage increment: callers MUST
// funnel through this method (directly or via one of the higher-level
// Update*BudgetUsageInMemory wrappers) rather than doing a plain
// Load → clone → mutate → Store, which races.
func (gs *LocalGovernanceStore) BumpBudgetUsage(ctx context.Context, budgetID string, cost float64) error {
	for {
		raw, exists := gs.budgets.Load(budgetID)
		if !exists || raw == nil {
			return nil
		}
		old, ok := raw.(*configstoreTables.TableBudget)
		if !ok || old == nil {
			return nil
		}
		clone := *old
		now := time.Now()
		if clone.ResetDuration != "" {
			if duration, err := configstoreTables.ParseDuration(clone.ResetDuration); err == nil {
				if now.Sub(clone.LastReset) >= duration {
					clone.CurrentUsage = 0
					clone.LastReset = now
				}
			}
		}
		clone.CurrentUsage += cost
		if gs.budgets.CompareAndSwap(budgetID, raw, &clone) {
			return nil
		}
	}
}

// BumpRateLimitUsage atomically increments the token and/or request counters on
// the rate limit identified by rateLimitID and, as a side effect, zeros the
// relevant counter / advances its LastReset when the rolling
// TokenResetDuration / RequestResetDuration has elapsed. Same CAS-retry
// contract as BumpBudgetUsage — no increment is ever dropped under
// concurrent callers. No-op when the rate limit is absent.
func (gs *LocalGovernanceStore) BumpRateLimitUsage(ctx context.Context, rateLimitID string, tokensUsed int64, shouldUpdateTokens, shouldUpdateRequests bool) error {
	for {
		raw, exists := gs.rateLimits.Load(rateLimitID)
		if !exists || raw == nil {
			return nil
		}
		old, ok := raw.(*configstoreTables.TableRateLimit)
		if !ok || old == nil {
			return nil
		}
		clone := *old
		now := time.Now()
		if clone.TokenResetDuration != nil {
			if duration, err := configstoreTables.ParseDuration(*clone.TokenResetDuration); err == nil {
				if now.Sub(clone.TokenLastReset) >= duration {
					clone.TokenCurrentUsage = 0
					clone.TokenLastReset = now
				}
			}
		}
		if clone.RequestResetDuration != nil {
			if duration, err := configstoreTables.ParseDuration(*clone.RequestResetDuration); err == nil {
				if now.Sub(clone.RequestLastReset) >= duration {
					clone.RequestCurrentUsage = 0
					clone.RequestLastReset = now
				}
			}
		}
		if shouldUpdateTokens {
			clone.TokenCurrentUsage += tokensUsed
		}
		if shouldUpdateRequests {
			clone.RequestCurrentUsage++
		}
		if gs.rateLimits.CompareAndSwap(rateLimitID, raw, &clone) {
			return nil
		}
	}
}

// ResetBudgetAt atomically zeros the budget's CurrentUsage and advances its
// LastReset to newLastReset, provided the currently-stored budget has an
// older LastReset. Returns the reset budget and true when the CAS succeeds;
// (nil, false) if the budget is absent or another writer has already advanced
// LastReset to at least newLastReset. Callers (e.g. ResetExpiredBudgetsInMemory)
// use the false return to skip the DB-persistence and reference-refresh work
// that would otherwise be redundant.
func (gs *LocalGovernanceStore) ResetBudgetAt(ctx context.Context, budgetID string, newLastReset time.Time) (*configstoreTables.TableBudget, bool) {
	for {
		raw, exists := gs.budgets.Load(budgetID)
		if !exists || raw == nil {
			return nil, false
		}
		old, ok := raw.(*configstoreTables.TableBudget)
		if !ok || old == nil {
			return nil, false
		}
		if !old.LastReset.Before(newLastReset) {
			// Someone else already advanced LastReset past ours, or the reset
			// window hasn't actually opened relative to the stored snapshot.
			return nil, false
		}
		clone := *old
		clone.CurrentUsage = 0
		clone.LastReset = newLastReset
		if gs.budgets.CompareAndSwap(budgetID, raw, &clone) {
			return &clone, true
		}
	}
}

// ResetRateLimitAt atomically resets one or both rate-limit counters on the
// rate limit identified by rateLimitID. A non-nil tokenNewLastReset resets the
// token counter and advances TokenLastReset; similarly for
// requestNewLastReset. Each reset is conditional on the corresponding
// LastReset currently being strictly older than the supplied target, so
// concurrent resetters collapse into a single successful write. Returns the
// updated snapshot and true when at least one counter was reset; (nil, false)
// otherwise.
func (gs *LocalGovernanceStore) ResetRateLimitAt(ctx context.Context, rateLimitID string, tokenNewLastReset, requestNewLastReset *time.Time) (*configstoreTables.TableRateLimit, bool) {
	if tokenNewLastReset == nil && requestNewLastReset == nil {
		return nil, false
	}
	for {
		raw, exists := gs.rateLimits.Load(rateLimitID)
		if !exists || raw == nil {
			return nil, false
		}
		old, ok := raw.(*configstoreTables.TableRateLimit)
		if !ok || old == nil {
			return nil, false
		}
		clone := *old
		didReset := false
		if tokenNewLastReset != nil && old.TokenLastReset.Before(*tokenNewLastReset) {
			clone.TokenCurrentUsage = 0
			clone.TokenLastReset = *tokenNewLastReset
			didReset = true
		}
		if requestNewLastReset != nil && old.RequestLastReset.Before(*requestNewLastReset) {
			clone.RequestCurrentUsage = 0
			clone.RequestLastReset = *requestNewLastReset
			didReset = true
		}
		if !didReset {
			return nil, false
		}
		if gs.rateLimits.CompareAndSwap(rateLimitID, raw, &clone) {
			return &clone, true
		}
	}
}

// GetGovernanceData returns a snapshot of the current governance data.
func (gs *LocalGovernanceStore) GetGovernanceData(ctx context.Context) *GovernanceData {
	refreshVKAssociations := func(vk *configstoreTables.TableVirtualKey) {
		if vk == nil {
			return
		}
		// Cross-reference live budget/rate limit from standalone maps
		// (usage updates clone into budgets/rateLimits maps, so embedded pointers go stale)
		// Hydrate multi-budgets from live sync.Map
		if len(vk.Budgets) > 0 {
			liveBudgets := make([]configstoreTables.TableBudget, 0, len(vk.Budgets))
			for _, b := range vk.Budgets {
				if lb, exists := gs.budgets.Load(b.ID); exists && lb != nil {
					if budget, ok := lb.(*configstoreTables.TableBudget); ok {
						liveBudgets = append(liveBudgets, *budget)
					}
				}
			}
			vk.Budgets = liveBudgets
		}
		if len(vk.RateLimits) > 0 {
			hydrateVirtualKeyRateLimits(vk, gs)
		}
		if len(vk.AllowedModelConfigs) > 0 {
			configs := make([]configstoreTables.TableAllowedModelConfig, len(vk.AllowedModelConfigs))
			copy(configs, vk.AllowedModelConfigs)
			for i := range configs {
				// Hydrate provider config multi-budgets
				if len(configs[i].Budgets) > 0 {
					liveBudgets := make([]configstoreTables.TableBudget, 0, len(configs[i].Budgets))
					for _, b := range configs[i].Budgets {
						if lb, exists := gs.budgets.Load(b.ID); exists && lb != nil {
							if budget, ok := lb.(*configstoreTables.TableBudget); ok {
								liveBudgets = append(liveBudgets, *budget)
							}
						}
					}
					configs[i].Budgets = liveBudgets
				}
				configs[i].RateLimits = hydrateRateLimitSlice(configs[i].RateLimits, gs)
			}
			vk.AllowedModelConfigs = configs
		}
	}

	virtualKeys := make(map[string]*configstoreTables.TableVirtualKey)
	gs.virtualKeys.Range(func(key, value interface{}) bool {
		vk, ok := value.(*configstoreTables.TableVirtualKey)
		if !ok || vk == nil {
			return true // continue
		}
		clone := *vk
		refreshVKAssociations(&clone)
		virtualKeys[key.(string)] = &clone
		return true // continue iteration
	})
	organizations := make(map[string]*configstoreTables.TableOrganization)
	gs.organizations.Range(func(key, value interface{}) bool {
		org, ok := value.(*configstoreTables.TableOrganization)
		if !ok || org == nil {
			return true
		}
		clone := *org
		organizations[key.(string)] = &clone
		return true
	})
	budgets := make(map[string]*configstoreTables.TableBudget)
	gs.budgets.Range(func(key, value interface{}) bool {
		budget, ok := value.(*configstoreTables.TableBudget)
		if !ok || budget == nil {
			return true // continue
		}
		budgets[key.(string)] = budget
		return true // continue iteration
	})
	rateLimits := make(map[string]*configstoreTables.TableRateLimit)
	gs.rateLimits.Range(func(key, value interface{}) bool {
		rateLimit, ok := value.(*configstoreTables.TableRateLimit)
		if !ok || rateLimit == nil {
			return true // continue
		}
		rateLimits[key.(string)] = rateLimit
		return true // continue iteration
	})
	routingRules := make(map[string]*configstoreTables.TableRoutingRule)
	gs.routingRules.Range(func(key, value any) bool {
		rules, ok := value.([]*configstoreTables.TableRoutingRule)
		if !ok || rules == nil {
			return true // continue
		}
		// Flatten the rules array (stored as []*TableRoutingRule by scope:scopeID)
		for _, rule := range rules {
			if rule != nil {
				routingRules[rule.ID] = rule
			}
		}
		return true // continue iteration
	})
	var modelConfigsList []*configstoreTables.TableModelConfig
	gs.modelConfigs.Range(func(key, value any) bool {
		mc, ok := value.(*configstoreTables.TableModelConfig)
		if !ok || mc == nil {
			return true // continue
		}
		// Cross-reference live budget/rate limit from standalone maps
		// (usage updates clone into budgets/rateLimits maps, so embedded pointers go stale)
		clone := *mc
		hydrateModelConfigGovernance(&clone, gs)
		modelConfigsList = append(modelConfigsList, &clone)
		return true // continue iteration
	})
	var providersList []*configstoreTables.TableProvider
	gs.providers.Range(func(key, value interface{}) bool {
		p, ok := value.(*configstoreTables.TableProvider)
		if !ok || p == nil {
			return true // continue
		}
		// Cross-reference live budget/rate limit from standalone maps
		clone := *p
		hydrateProviderGovernance(&clone, gs)
		providersList = append(providersList, &clone)
		return true // continue iteration
	})
	// Sort slice fields by CreatedAt so responses are sent in consistent order
	sort.Slice(modelConfigsList, func(i, j int) bool {
		return modelConfigsList[i].CreatedAt.Before(modelConfigsList[j].CreatedAt)
	})
	sort.Slice(providersList, func(i, j int) bool {
		return providersList[i].CreatedAt.Before(providersList[j].CreatedAt)
	})
	return &GovernanceData{
		VirtualKeys:   virtualKeys,
		Organizations: organizations,
		Budgets:       budgets,
		RateLimits:    rateLimits,
		RoutingRules:  routingRules,
		ModelConfigs:  modelConfigsList,
		Providers:     providersList,
	}
}

// storeVirtualKey indexes a virtual key by governance_virtual_keys.id (lock-free).
func (gs *LocalGovernanceStore) storeVirtualKey(vk *configstoreTables.TableVirtualKey) {
	if vk == nil || vk.ID == "" {
		return
	}
	gs.virtualKeys.Store(vk.ID, vk)
}

// GetVirtualKey retrieves a virtual key by ID (lock-free).
func (gs *LocalGovernanceStore) GetVirtualKey(ctx context.Context, vkKey string) (*configstoreTables.TableVirtualKey, bool) {
	value, exists := gs.virtualKeys.Load(vkKey)
	if !exists || value == nil {
		return nil, false
	}
	vk, ok := value.(*configstoreTables.TableVirtualKey)
	if !ok || vk == nil {
		return nil, false
	}
	return vk, true
}

// CheckRateLimit checks rate limits for tokens and requests across categories
func (gs *LocalGovernanceStore) CheckRateLimit(ctx context.Context, entityWiseRateLimits EntityWiseRateLimits, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	for entity, rateLimits := range entityWiseRateLimits {
		for _, rateLimit := range rateLimits {
			var violations []string
			// Check if rate limit needs reset (in-memory check)
			// Track which limits are expired so we can skip only those specific checks
			tokenLimitExpired := false
			if rateLimit.TokenResetDuration != nil {
				if duration, err := configstoreTables.ParseDuration(*rateLimit.TokenResetDuration); err == nil {
					if time.Since(rateLimit.TokenLastReset) >= duration {
						// Token rate limit expired but hasn't been reset yet - skip token check only
						tokenLimitExpired = true
					}
				}
			}
			requestLimitExpired := false
			if rateLimit.RequestResetDuration != nil {
				if duration, err := configstoreTables.ParseDuration(*rateLimit.RequestResetDuration); err == nil {
					if time.Since(rateLimit.RequestLastReset) >= duration {
						// Request rate limit expired but hasn't been reset yet - skip request check only
						requestLimitExpired = true
					}
				}
			}

			tokensBaseline, exists := tokensBaselines[rateLimit.ID]
			if !exists {
				tokensBaseline = 0
			}
			requestsBaseline, exists := requestsBaselines[rateLimit.ID]
			if !exists {
				requestsBaseline = 0
			}

			// Token limits - check if total usage (local + remote baseline) exceeds limit
			// Skip this check if token limit has expired
			if !tokenLimitExpired && rateLimit.TokenMaxLimit != nil && rateLimit.TokenCurrentUsage+tokensBaseline >= *rateLimit.TokenMaxLimit {
				duration := "unknown"
				if rateLimit.TokenResetDuration != nil {
					duration = *rateLimit.TokenResetDuration
				}
				violations = append(violations, fmt.Sprintf("token limit exceeded (%d/%d, resets every %s)",
					rateLimit.TokenCurrentUsage+tokensBaseline, *rateLimit.TokenMaxLimit, duration))
			}

			// Request limits - check if total usage (local + remote baseline) exceeds limit
			// Skip this check if request limit has expired
			if !requestLimitExpired && rateLimit.RequestMaxLimit != nil && rateLimit.RequestCurrentUsage+requestsBaseline >= *rateLimit.RequestMaxLimit {
				duration := "unknown"
				if rateLimit.RequestResetDuration != nil {
					duration = *rateLimit.RequestResetDuration
				}
				violations = append(violations, fmt.Sprintf("request limit exceeded (%d/%d, resets every %s)",
					rateLimit.RequestCurrentUsage+requestsBaseline, *rateLimit.RequestMaxLimit, duration))
			}

			if len(violations) > 0 {
				// Soft limit: allow the request through — usage is still tracked and
				// tokens_used/request % will be >= 100. Pair with a routing rule to switch models.
				if rateLimit.SoftLimit != nil && *rateLimit.SoftLimit {
					gs.logger.Debug("LocalStore CheckRateLimit: Rate limit %s is soft-limited, allowing request through", rateLimit.ID)
					continue
				}
				// Determine specific violation type
				decision := DecisionRateLimited // Default to general rate limited decision
				if len(violations) == 1 {
					if strings.Contains(violations[0], "token") {
						decision = DecisionTokenLimited // More specific violation type
					} else if strings.Contains(violations[0], "request") {
						decision = DecisionRequestLimited // More specific violation type
					}
				}
				return decision, fmt.Errorf("rate limit violated for %s: %s", entity, violations)
			}
		}
	}
	return DecisionAllow, nil
}

// CalculateBudgetCost computes dollar cost from config_models token pricing.
// Returns 0 when the model is unknown or rates are unset.
func (gs *LocalGovernanceStore) CalculateBudgetCost(provider schemas.ModelProvider, model string, promptTokens, completionTokens int) float64 {
	if model == "" || provider == "" {
		return 0
	}
	key := fmt.Sprintf("%s:%s", string(provider), model)
	value, ok := gs.configModels.Load(key)
	if !ok || value == nil {
		return 0
	}
	configModel, ok := value.(*configstoreTables.TableModel)
	if !ok || configModel == nil {
		return 0
	}
	var cost float64
	if configModel.InputCostPerToken != nil {
		cost += float64(promptTokens) * *configModel.InputCostPerToken
	}
	if configModel.OutputCostPerToken != nil {
		cost += float64(completionTokens) * *configModel.OutputCostPerToken
	}
	return cost
}

// GetModelCostPerToken returns the per-token input and output cost for a model.
// Returns 0.0, 0.0 when the model is unknown or rates are unset.
func (gs *LocalGovernanceStore) GetModelCostPerToken(provider schemas.ModelProvider, model string) (inputCost, outputCost float64) {
	if model == "" || provider == "" {
		return 0, 0
	}
	key := fmt.Sprintf("%s:%s", string(provider), model)
	value, ok := gs.configModels.Load(key)
	if !ok || value == nil {
		return 0, 0
	}
	configModel, ok := value.(*configstoreTables.TableModel)
	if !ok || configModel == nil {
		return 0, 0
	}
	if configModel.InputCostPerToken != nil {
		inputCost = *configModel.InputCostPerToken
	}
	if configModel.OutputCostPerToken != nil {
		outputCost = *configModel.OutputCostPerToken
	}
	return inputCost, outputCost
}

// ResolveConfigProviderID maps a runtime provider key to config_providers.id.
func (gs *LocalGovernanceStore) ResolveConfigProviderID(provider schemas.ModelProvider) string {
	if provider == "" {
		return ""
	}
	value, ok := gs.providers.Load(string(provider))
	if !ok || value == nil {
		return ""
	}
	p, ok := value.(*configstoreTables.TableProvider)
	if !ok || p == nil || p.ID == "" {
		return ""
	}
	return p.ID
}

// ConfigModelEntry is one active config_models row used for semantic pool expansion.
type ConfigModelEntry struct {
	Provider string
	Model    string
}

// configModelProviderAndName resolves provider/model from a configModels map entry.
// Prefer fields on the row; fall back to the "providerName:modelName" map key.
func configModelProviderAndName(key string, m *configstoreTables.TableModel) (providerName, modelName string) {
	if m != nil {
		providerName = strings.TrimSpace(m.ProviderName)
		modelName = strings.TrimSpace(m.Name)
	}
	if providerName != "" && modelName != "" {
		return providerName, modelName
	}
	provider, model, ok := strings.Cut(key, ":")
	if !ok {
		return providerName, modelName
	}
	if providerName == "" {
		providerName = strings.TrimSpace(provider)
	}
	if modelName == "" {
		modelName = strings.TrimSpace(model)
	}
	return providerName, modelName
}

// collectConfigModelEntries walks the in-memory config_models index once.
// When providerFilter is non-empty, only that provider is returned (case-insensitive).
func (gs *LocalGovernanceStore) collectConfigModelEntries(providerFilter string) []ConfigModelEntry {
	if gs == nil {
		return nil
	}
	providerFilter = strings.TrimSpace(providerFilter)
	var entries []ConfigModelEntry
	gs.configModels.Range(func(key, value interface{}) bool {
		m, ok := value.(*configstoreTables.TableModel)
		if !ok || m == nil || m.Deleted {
			return true
		}
		keyStr, _ := key.(string)
		providerName, modelName := configModelProviderAndName(keyStr, m)
		if providerName == "" || modelName == "" {
			return true
		}
		if providerFilter != "" && !strings.EqualFold(providerName, providerFilter) {
			return true
		}
		entries = append(entries, ConfigModelEntry{Provider: providerName, Model: modelName})
		return true
	})
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].Provider != entries[j].Provider {
			return entries[i].Provider < entries[j].Provider
		}
		return entries[i].Model < entries[j].Model
	})
	return entries
}

// ConfigModelNamesForProvider returns active (non-deleted) config_models names for a provider.
func (gs *LocalGovernanceStore) ConfigModelNamesForProvider(provider string) []string {
	entries := gs.collectConfigModelEntries(provider)
	if len(entries) == 0 {
		return nil
	}
	names := make([]string, len(entries))
	for i := range entries {
		names[i] = entries[i].Model
	}
	return names
}

// AllConfigModelEntries returns every active config_models provider/name pair.
func (gs *LocalGovernanceStore) AllConfigModelEntries() []ConfigModelEntry {
	return gs.collectConfigModelEntries("")
}

// ResolveConfigModelID maps provider + model name to config_models.id.
func (gs *LocalGovernanceStore) ResolveConfigModelID(provider schemas.ModelProvider, model string) string {
	if provider == "" || model == "" {
		return ""
	}
	key := fmt.Sprintf("%s:%s", string(provider), model)
	value, ok := gs.configModels.Load(key)
	if !ok || value == nil {
		return ""
	}
	m, ok := value.(*configstoreTables.TableModel)
	if !ok || m == nil || m.ID == "" {
		return ""
	}
	return m.ID
}

// ResolveConfigModelServiceID maps provider + model name to config_models.service_id.
func (gs *LocalGovernanceStore) ResolveConfigModelServiceID(provider schemas.ModelProvider, model string) string {
	if provider == "" || model == "" {
		return ""
	}
	key := fmt.Sprintf("%s:%s", string(provider), model)
	value, ok := gs.configModels.Load(key)
	if !ok || value == nil {
		return ""
	}
	m, ok := value.(*configstoreTables.TableModel)
	if !ok || m == nil || m.ServiceID == nil {
		return ""
	}
	return strings.TrimSpace(*m.ServiceID)
}

// upsertConfigModelInMemory applies a config_models catalog row to the service-id lookup map.
// Keys are "providerName:modelName", matching ResolveConfigModelServiceID.
func (gs *LocalGovernanceStore) upsertConfigModelInMemory(model *configstoreTables.TableModel) {
	if model == nil {
		return
	}
	providerName := strings.TrimSpace(model.ProviderName)
	if providerName == "" && model.ProviderID != "" {
		gs.providers.Range(func(_, value interface{}) bool {
			provider, ok := value.(*configstoreTables.TableProvider)
			if !ok || provider == nil || provider.ID != model.ProviderID {
				return true
			}
			providerName = strings.TrimSpace(provider.Name)
			return false
		})
	}
	if providerName == "" || strings.TrimSpace(model.Name) == "" {
		return
	}
	key := fmt.Sprintf("%s:%s", providerName, model.Name)
	if model.Deleted {
		gs.configModels.Delete(key)
		return
	}
	clone := *model
	clone.ProviderName = providerName
	gs.configModels.Store(key, &clone)
}

// Generic check budget method
// The idea is to keep this as a common method for checking all budgets. The entire business logic resides in here
func (gs *LocalGovernanceStore) CheckBudget(ctx context.Context, entityWiseBudgets EntityWiseBudgets, baselines map[string]float64) (Decision, error) {
	// Check each budget in hierarchy order using in-memory data
	for entity, budgets := range entityWiseBudgets {
		for _, budget := range budgets { // Check if budget needs reset (in-memory check)
			if budget.ResetDuration != "" {
				if duration, err := configstoreTables.ParseDuration(budget.ResetDuration); err == nil {
					if time.Since(budget.LastReset) >= duration {
						// Budget expired but hasn't been reset yet - treat as reset
						// Note: actual reset will happen in post-hook via AtomicBudgetUpdate
						gs.logger.Debug("LocalStore CheckBudget: Budget %s (%s) expired, skipping check", budget.ID, entity)
						continue // Skip budget check for expired budgets
					}
				}
			}
			baseline, exists := baselines[budget.ID]
			if !exists {
				baseline = 0
			}
			gs.logger.Debug("LocalStore CheckBudget: Checking %s budget %s: local=%.4f, remote=%.4f, total=%.4f, limit=%.4f",
				entity, budget.ID, budget.CurrentUsage, baseline, budget.CurrentUsage+baseline, budget.MaxLimit)
			// Check if current usage (local + remote baseline) exceeds budget limit
			if budget.CurrentUsage+baseline >= budget.MaxLimit {
				gs.logger.Debug("LocalStore CheckBudget: Budget %s EXCEEDED", budget.ID)
				// Soft limit: allow the request through — usage is still tracked and
				// budget_used % will be >= 100. Pair with a routing rule to switch models.
				if budget.SoftLimit != nil && *budget.SoftLimit {
					gs.logger.Debug("LocalStore CheckBudget: Budget %s is soft-limited, allowing request through", budget.ID)
					continue
				}
				return DecisionBudgetExceeded, fmt.Errorf("%s budget exceeded: %.4f >= %.4f dollars",
					entity, budget.CurrentUsage+baseline, budget.MaxLimit)
			}
		}
	}
	return DecisionAllow, nil
}

// CheckVirtualKeyBudget performs virtual key level budget checking using in-memory store data (lock-free for high performance)
func (gs *LocalGovernanceStore) CheckVirtualKeyBudget(ctx context.Context, vk *configstoreTables.TableVirtualKey, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if vk == nil {
		return DecisionVirtualKeyNotFound, fmt.Errorf("virtual key cannot be nil")
	}
	// This is to prevent nil pointer dereference
	if baselines == nil {
		baselines = map[string]float64{}
	}
	// Extract provider from request
	var provider schemas.ModelProvider
	if request != nil {
		provider = request.Provider
	}
	// Use helper to collect budgets and their names (lock-free)
	budgetsWithCategories := gs.collectBudgetsFromHierarchy(ctx, vk, provider)
	gs.logger.Debug("LocalStore CheckBudget: Received %d baselines from remote nodes", len(baselines))
	for budgetID, baseline := range baselines {
		gs.logger.Debug("  - Baseline for budget %s: %.4f", budgetID, baseline)
	}
	return gs.CheckBudget(ctx, budgetsWithCategories, baselines)
}

// CheckProviderBudget performs budget checking for provider-level configs (lock-free for high performance)
func (gs *LocalGovernanceStore) CheckProviderBudget(ctx context.Context, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	// This is to prevent nil pointer dereference
	if baselines == nil {
		baselines = map[string]float64{}
	}
	// Extract provider from request
	var provider schemas.ModelProvider
	if request != nil {
		provider = request.Provider
	}
	// Get provider config
	providerKey := string(provider)
	value, exists := gs.providers.Load(providerKey)
	if !exists || value == nil {
		// No provider config found, allow request
		return DecisionAllow, nil
	}
	providerTable, ok := value.(*configstoreTables.TableProvider)
	if !ok || providerTable == nil || len(providerTable.Budgets) == 0 {
		// No budget configured for provider, allow request
		return DecisionAllow, nil
	}
	budgets := loadLiveBudgets(gs, ctx, providerTable.Budgets)
	if len(budgets) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudget(ctx, map[string][]*configstoreTables.TableBudget{providerKey: budgets}, baselines)
}

// CheckProviderRateLimit checks provider-level rate limits and returns evaluation result if violated
func (gs *LocalGovernanceStore) CheckProviderRateLimit(ctx context.Context, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	// Extract provider from request
	var provider schemas.ModelProvider
	if request != nil {
		provider = request.Provider
	}
	// Get provider config
	providerKey := string(provider)
	value, exists := gs.providers.Load(providerKey)
	if !exists || value == nil {
		// No provider config found, allow request
		return DecisionAllow, nil
	}
	providerTable, ok := value.(*configstoreTables.TableProvider)
	if !ok || providerTable == nil || len(providerTable.RateLimits) == 0 {
		// No rate limit configured for provider, allow request
		return DecisionAllow, nil
	}
	rateLimits := loadLiveRateLimits(gs, ctx, providerTable.RateLimits)
	if len(rateLimits) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckRateLimit(ctx, EntityWiseRateLimits{providerKey: rateLimits}, tokensBaselines, requestsBaselines)
}

// findModelOnlyConfig looks up a model-only config (no provider) with cross-provider model name normalization.
// Returns the matching config and the display name for error messages.
func (gs *LocalGovernanceStore) findModelOnlyConfig(ctx context.Context, model string) (*configstoreTables.TableModelConfig, string) {
	// If modelMatcher is available, try normalized base model name first (cross-provider matching)
	if gs.modelCatalog != nil {
		baseName := gs.modelCatalog.GetBaseModelName(model)
		if baseName != model {
			if value, exists := gs.modelConfigs.Load(baseName); exists && value != nil {
				if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
					return mc, baseName
				}
			}
		}
	}
	// Always try direct lookup by original model name as fallback
	if value, exists := gs.modelConfigs.Load(model); exists && value != nil {
		if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
			return mc, model
		}
	}
	return nil, ""
}

// CheckModelBudget performs budget checking for model-level configs (lock-free for high performance)
func (gs *LocalGovernanceStore) CheckModelBudget(ctx context.Context, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	// This is to prevent nil pointer dereference
	if baselines == nil {
		baselines = map[string]float64{}
	}
	// Extract model and provider from request
	var model string
	var provider *schemas.ModelProvider
	if request != nil {
		model = request.Model
		if request.Provider != "" {
			provider = &request.Provider
		}
	}
	// Collect model configs to check: model+provider (if exists) AND model-only (if exists)
	entityWiseBudgets := EntityWiseBudgets{}
	// Check model+provider config first (more specific) - if provider is provided
	if provider != nil {
		key := fmt.Sprintf("%s:%s", model, string(*provider))
		if value, exists := gs.modelConfigs.Load(key); exists && value != nil {
			if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil && len(mc.Budgets) > 0 {
				if budgets := loadLiveBudgets(gs, ctx, mc.Budgets); len(budgets) > 0 {
					key := fmt.Sprintf("Model:%s:Provider:%s", mc.ModelName, *provider)
					entityWiseBudgets[key] = budgets
				}
			}
		}
	}
	// Always check model-only config (if exists) - regardless of whether model+provider config exists
	// Uses findModelOnlyConfig for cross-provider model name normalization
	if mc, _ := gs.findModelOnlyConfig(ctx, model); mc != nil && len(mc.Budgets) > 0 {
		if budgets := loadLiveBudgets(gs, ctx, mc.Budgets); len(budgets) > 0 {
			key := fmt.Sprintf("Model:%s", mc.ModelName)
			entityWiseBudgets[key] = budgets
		}
	}
	return gs.CheckBudget(ctx, entityWiseBudgets, baselines)
}

// CheckOrgHierarchyBudget checks org-level budgets walking up the parent chain.
func (gs *LocalGovernanceStore) CheckOrgHierarchyBudget(ctx context.Context, orgID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if orgID == "" {
		return DecisionAllow, nil
	}
	if baselines == nil {
		baselines = map[string]float64{}
	}
	entityWiseBudgets := make(EntityWiseBudgets)
	seen := map[string]bool{}
	gs.appendOrgHierarchyBudgets(orgID, entityWiseBudgets, seen)
	if len(entityWiseBudgets) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudget(ctx, entityWiseBudgets, baselines)
}

// CheckOrgHierarchyRateLimit checks org-level rate limits walking up the parent chain.
func (gs *LocalGovernanceStore) CheckOrgHierarchyRateLimit(ctx context.Context, orgID string, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	if orgID == "" {
		return DecisionAllow, nil
	}
	if tokensBaselines == nil {
		tokensBaselines = map[string]int64{}
	}
	if requestsBaselines == nil {
		requestsBaselines = map[string]int64{}
	}
	rateLimitsWithCategories := map[string][]*configstoreTables.TableRateLimit{}
	seen := map[string]bool{}
	gs.appendOrgHierarchyRateLimits(orgID, rateLimitsWithCategories, seen)
	if len(rateLimitsWithCategories) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckRateLimit(ctx, rateLimitsWithCategories, tokensBaselines, requestsBaselines)
}

// budgetAppliesToAccounts reports whether a budget limits requests billed to accountIDs. A budget
// without a scoped account limits every account.
func budgetAppliesToAccounts(usage *configstoreTables.TableBudgetUsage, accountIDs []string) bool {
	if usage.ScopedAccountID == nil || *usage.ScopedAccountID == "" {
		return true
	}
	return slices.Contains(accountIDs, *usage.ScopedAccountID)
}

// collectBudgetUsagesByOwnerFK gathers BudgetUsage rows whose owner FK matches match.
func (gs *LocalGovernanceStore) collectBudgetUsagesByOwnerFK(entityKey string, match func(*configstoreTables.TableBudgetUsage) bool) map[string][]*configstoreTables.TableBudgetUsage {
	var usages []*configstoreTables.TableBudgetUsage
	gs.budgetUsages.Range(func(_, value interface{}) bool {
		usage, ok := value.(*configstoreTables.TableBudgetUsage)
		if !ok || usage == nil || !match(usage) {
			return true
		}
		usages = append(usages, usage)
		return true
	})
	if len(usages) == 0 {
		return nil
	}
	return map[string][]*configstoreTables.TableBudgetUsage{entityKey: usages}
}

// budgetUsagePeriodStart returns the start of the current spend window for a BudgetUsage row.
// Rows that have never been reset fall back to their creation time.
func budgetUsagePeriodStart(usage *configstoreTables.TableBudgetUsage) time.Time {
	if usage.LastReset != nil && !usage.LastReset.IsZero() {
		return *usage.LastReset
	}
	return usage.CreatedAt
}

// isBudgetUsagePeriodExpired reports whether the row's spend window has already elapsed, which
// makes its current_usage stale. The reset worker owns zeroing such rows; checks skip them so
// a request is never rejected for spend that belongs to a completed period.
func isBudgetUsagePeriodExpired(usage *configstoreTables.TableBudgetUsage, now time.Time) bool {
	if usage == nil || usage.ResetDuration == "" {
		return false
	}
	duration, err := configstoreTables.ParseDuration(usage.ResetDuration)
	if err != nil {
		return false
	}
	periodStart := budgetUsagePeriodStart(usage)
	if periodStart.IsZero() {
		return false
	}
	return now.Sub(periodStart) >= duration
}

// CheckBudgetUsage compares BudgetUsage current_usage against max_limit.
// Soft-limited rows never block the request: usage keeps accruing and routing rules can
// react through soft_limit_exceeded.
func (gs *LocalGovernanceStore) CheckBudgetUsage(ctx context.Context, entityWiseUsages map[string][]*configstoreTables.TableBudgetUsage, baselines map[string]float64) (Decision, error) {
	if baselines == nil {
		baselines = map[string]float64{}
	}
	now := time.Now()
	for entity, usages := range entityWiseUsages {
		for _, usage := range usages {
			if usage == nil {
				continue
			}
			if isBudgetUsagePeriodExpired(usage, now) {
				gs.logger.Debug("LocalStore CheckBudgetUsage: %s budget usage %s period expired, skipping check", entity, usage.ID)
				continue
			}
			baseline := baselines[usage.ID]
			total := usage.CurrentUsage + baseline
			gs.logger.Debug("LocalStore CheckBudgetUsage: Checking %s budget usage %s: usage=%.4f, baseline=%.4f, total=%.4f, limit=%.4f",
				entity, usage.ID, usage.CurrentUsage, baseline, total, usage.MaxLimit)
			if total < usage.MaxLimit {
				continue
			}
			if usage.SoftLimit {
				gs.logger.Debug("LocalStore CheckBudgetUsage: %s budget usage %s is soft-limited, allowing request through", entity, usage.ID)
				continue
			}
			return DecisionBudgetExceeded, fmt.Errorf("%s budget exceeded: %.4f >= %.4f dollars",
				entity, total, usage.MaxLimit)
		}
	}
	return DecisionAllow, nil
}

// SyncBudgetUsageFromDatabase installs a BudgetUsage row from DB into the cache.
// MPilot Rating owns current_usage; always overwrite the in-memory copy.
func (gs *LocalGovernanceStore) SyncBudgetUsageFromDatabase(ctx context.Context, usageID string, fromDB *configstoreTables.TableBudgetUsage) {
	if fromDB == nil || usageID == "" {
		return
	}
	clone := *fromDB
	gs.budgetUsages.Store(usageID, &clone)
}

// DeleteBudgetUsage removes a BudgetUsage row from the in-memory cache.
func (gs *LocalGovernanceStore) DeleteBudgetUsage(ctx context.Context, usageID string) {
	gs.budgetUsages.Delete(usageID)
}

// CheckServiceBudgetUsage checks BudgetUsage rows owned by service_id.
// Empty serviceID skips the check (DecisionAllow).
func (gs *LocalGovernanceStore) CheckServiceBudgetUsage(ctx context.Context, serviceID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if serviceID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("Service:"+serviceID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.ServiceID != nil && *u.ServiceID == serviceID && budgetAppliesToAccounts(u, accountIDs)
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// CheckProviderBudgetUsage checks BudgetUsage rows owned by provider_id (config_providers.id).
// Empty providerID skips the check (DecisionAllow).
func (gs *LocalGovernanceStore) CheckProviderBudgetUsage(ctx context.Context, providerID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if providerID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("Provider:"+providerID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.ProviderID != nil && *u.ProviderID == providerID && budgetAppliesToAccounts(u, accountIDs)
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// reindexAccountsByCustomerOrg rebuilds the customer-organization → accounts index from the
// account cache. Called after a full load and after every incremental account delta.
func (gs *LocalGovernanceStore) reindexAccountsByCustomerOrg() {
	index := make(map[string][]*configstoreTables.TableAccount)
	gs.accounts.Range(func(_, value interface{}) bool {
		account, ok := value.(*configstoreTables.TableAccount)
		if !ok || account == nil || account.CustomerOrganizationID == nil {
			return true
		}
		orgID := strings.TrimSpace(*account.CustomerOrganizationID)
		if orgID == "" {
			return true
		}
		index[orgID] = append(index[orgID], account)
		return true
	})
	gs.accountsMu.Lock()
	gs.accountsByCustomerOrgID = index
	gs.accountsMu.Unlock()
}

// accountsForCustomerOrg returns the accounts mapped to a customer organization.
func (gs *LocalGovernanceStore) accountsForCustomerOrg(orgID string) []*configstoreTables.TableAccount {
	gs.accountsMu.RLock()
	defer gs.accountsMu.RUnlock()
	return gs.accountsByCustomerOrgID[orgID]
}

// loadAccount returns the cached account for an ID, or nil when unknown.
func (gs *LocalGovernanceStore) loadAccount(accountID string) *configstoreTables.TableAccount {
	value, ok := gs.accounts.Load(accountID)
	if !ok || value == nil {
		return nil
	}
	account, ok := value.(*configstoreTables.TableAccount)
	if !ok {
		return nil
	}
	return account
}

// accountHierarchyIDs returns the account chain for an organization, walking child → parent.
// The second return value is false when the organization maps to more than one account, which
// makes the billing scope ambiguous and must be surfaced as an error rather than guessed.
func (gs *LocalGovernanceStore) accountHierarchyIDs(orgID string) ([]string, bool) {
	accounts := gs.accountsForCustomerOrg(orgID)
	if len(accounts) == 0 {
		return nil, true
	}
	if len(accounts) > 1 {
		return nil, false
	}
	var chain []string
	seen := map[string]bool{}
	for account := accounts[0]; account != nil && !seen[account.ID]; {
		seen[account.ID] = true
		chain = append(chain, account.ID)
		if account.ParentAccount == nil {
			break
		}
		parentID := strings.TrimSpace(*account.ParentAccount)
		if parentID == "" {
			break
		}
		account = gs.loadAccount(parentID)
	}
	return chain, true
}

// BillingAccountIDs returns the account chain requests of orgID are billed to, leaf first. It is
// empty when the organization maps to no account, or to several (PreLLM rejects that separately).
func (gs *LocalGovernanceStore) BillingAccountIDs(orgID string) []string {
	orgID = strings.TrimSpace(orgID)
	if orgID == "" {
		return nil
	}
	accountIDs, _ := gs.accountHierarchyIDs(orgID)
	return accountIDs
}

// ResolveLeafAccountExternalID returns the external_id of the leaf billing account for orgID.
// The leaf is the first account in the child→parent hierarchy. Empty when the organization
// maps to zero or multiple accounts, or when the leaf account has no external_id set.
func (gs *LocalGovernanceStore) ResolveLeafAccountExternalID(orgID string) string {
	orgID = strings.TrimSpace(orgID)
	if orgID == "" {
		return ""
	}
	accountIDs, unique := gs.accountHierarchyIDs(orgID)
	if !unique || len(accountIDs) == 0 {
		return ""
	}
	leaf := gs.loadAccount(accountIDs[0])
	if leaf == nil || leaf.ExternalID == nil {
		return ""
	}
	return strings.TrimSpace(*leaf.ExternalID)
}

// CheckLeafAccountExternalID rejects PreLLM when the organization has no billing account,
// the leaf account cannot be loaded, or that account's external_id is missing. Rating uses
// external_id as billingAccountRef, so the request must not reach the model without it.
func (gs *LocalGovernanceStore) CheckLeafAccountExternalID(orgID string) (Decision, error) {
	orgID = strings.TrimSpace(orgID)
	if orgID == "" {
		return DecisionAllow, nil
	}
	accountIDs, unique := gs.accountHierarchyIDs(orgID)
	if !unique {
		return DecisionAccountAmbiguous, fmt.Errorf("multiple accounts for organization %s", orgID)
	}
	if len(accountIDs) == 0 {
		return DecisionMissingAccount, fmt.Errorf("no billing account for organization %s", orgID)
	}
	leaf := gs.loadAccount(accountIDs[0])
	if leaf == nil {
		return DecisionMissingAccount, fmt.Errorf(
			"billing account %s for organization %s could not be loaded", accountIDs[0], orgID)
	}
	if leaf.ExternalID == nil || strings.TrimSpace(*leaf.ExternalID) == "" {
		return DecisionMissingAccountExternalID, fmt.Errorf(
			"set external_id on account %s for organization %s", leaf.ID, orgID)
	}
	return DecisionAllow, nil
}

func (gs *LocalGovernanceStore) orgUnitIDForUser(userID string) string {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return ""
	}
	value, ok := gs.userOrgUnits.Load(userID)
	if !ok {
		return ""
	}
	mapping, ok := value.(*configstoreTables.TableUserOrgUnit)
	if !ok || mapping == nil || mapping.OrgUnitID == nil {
		return ""
	}
	return strings.TrimSpace(*mapping.OrgUnitID)
}

// OrgUnitName returns the display name of an organizational unit, or empty when it is unknown.
func (gs *LocalGovernanceStore) OrgUnitName(orgUnitID string) string {
	orgUnit := gs.loadOrgUnit(strings.TrimSpace(orgUnitID))
	if orgUnit == nil {
		return ""
	}
	return strings.TrimSpace(orgUnit.Name)
}

func (gs *LocalGovernanceStore) loadOrgUnit(orgUnitID string) *configstoreTables.TableOrgUnit {
	if orgUnitID == "" {
		return nil
	}
	value, ok := gs.orgUnits.Load(orgUnitID)
	if !ok {
		return nil
	}
	orgUnit, ok := value.(*configstoreTables.TableOrgUnit)
	if !ok {
		return nil
	}
	return orgUnit
}

// orgUnitHierarchyIDs walks child → parent via OrgUnit.parent_id. Cycles stop the walk.
func (gs *LocalGovernanceStore) orgUnitHierarchyIDs(orgUnitID string) []string {
	orgUnitID = strings.TrimSpace(orgUnitID)
	if orgUnitID == "" {
		return nil
	}
	var chain []string
	seen := map[string]bool{}
	for id := orgUnitID; id != "" && !seen[id]; {
		seen[id] = true
		chain = append(chain, id)
		orgUnit := gs.loadOrgUnit(id)
		if orgUnit == nil || orgUnit.ParentID == nil {
			break
		}
		id = strings.TrimSpace(*orgUnit.ParentID)
	}
	return chain
}

// CheckOrgUnitBudgetUsage checks BudgetUsage rows owned by org_unit_id.
func (gs *LocalGovernanceStore) CheckOrgUnitBudgetUsage(ctx context.Context, orgUnitID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if orgUnitID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("OrgUnit:"+orgUnitID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.OrgUnitID != nil && *u.OrgUnitID == orgUnitID && budgetAppliesToAccounts(u, accountIDs)
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// CheckOrgUnitHierarchyBudgetUsage checks org-unit BudgetUsage independently of user-scoped
// rows. For each user, the leaf org unit (users.org_unit_id) and each ancestor is checked.
func (gs *LocalGovernanceStore) CheckOrgUnitHierarchyBudgetUsage(ctx context.Context, userIDs []string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	seenOrgUnits := map[string]bool{}
	for _, userID := range uniqueNonEmptyStrings(userIDs...) {
		leafID := gs.orgUnitIDForUser(userID)
		if leafID == "" {
			continue
		}
		for _, orgUnitID := range gs.orgUnitHierarchyIDs(leafID) {
			if seenOrgUnits[orgUnitID] {
				continue
			}
			seenOrgUnits[orgUnitID] = true
			decision, err := gs.CheckOrgUnitBudgetUsage(ctx, orgUnitID, accountIDs, request, baselines)
			if err != nil || decision != DecisionAllow {
				return decision, err
			}
		}
	}
	return DecisionAllow, nil
}

// ResolveLeafOrgUnitID returns the first org_unit_id among userIDs (order preserved).
func (gs *LocalGovernanceStore) ResolveLeafOrgUnitID(userIDs ...string) string {
	for _, userID := range uniqueNonEmptyStrings(userIDs...) {
		if orgUnitID := gs.orgUnitIDForUser(userID); orgUnitID != "" {
			return orgUnitID
		}
	}
	return ""
}

// ResolveOrgUnitHierarchyIDs resolves the first available user org unit and returns
// its leaf-to-root hierarchy.
func (gs *LocalGovernanceStore) ResolveOrgUnitHierarchyIDs(userIDs ...string) []string {
	return gs.orgUnitHierarchyIDs(gs.ResolveLeafOrgUnitID(userIDs...))
}

// GetOrgUnitAllowedModelConfigs returns model policies for the supplied org-unit chain.
func (gs *LocalGovernanceStore) GetOrgUnitAllowedModelConfigs(orgUnitIDs []string) []configstoreTables.TableAllowedModelConfig {
	gs.orgUnitConfigsMu.RLock()
	defer gs.orgUnitConfigsMu.RUnlock()

	var configs []configstoreTables.TableAllowedModelConfig
	for _, orgUnitID := range orgUnitIDs {
		configs = append(configs, gs.orgUnitConfigsByOrgUnitID[orgUnitID]...)
	}
	return configs
}

// GetOrgUnitProviderAccessPolicy merges provider policies for the supplied org-unit
// chain using most-restrictive-wins semantics.
func (gs *LocalGovernanceStore) GetOrgUnitProviderAccessPolicy(orgUnitIDs []string) *configstoreTables.ProviderAccessPolicyRT {
	gs.orgUnitProviderAccessMu.RLock()
	defer gs.orgUnitProviderAccessMu.RUnlock()

	var policies []*configstore.ProviderAccessPolicy
	for _, orgUnitID := range orgUnitIDs {
		rows := gs.orgUnitProviderAccessByOrgUnitID[orgUnitID]
		if len(rows) == 0 {
			continue
		}
		if policy := configstore.AggregateProviderAccess(rows); policy != nil {
			policies = append(policies, policy)
		}
	}
	return configstore.MergeProviderAccessPolicies(policies...)
}

// ResolveGovernanceUserID returns the first non-empty user ID from the candidates.
func (gs *LocalGovernanceStore) ResolveGovernanceUserID(userIDs ...string) string {
	ids := uniqueNonEmptyStrings(userIDs...)
	if len(ids) == 0 {
		return ""
	}
	return ids[0]
}

// GetUserAllowedModelConfigs returns model policies for a single user.
func (gs *LocalGovernanceStore) GetUserAllowedModelConfigs(userID string) []configstoreTables.TableAllowedModelConfig {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil
	}
	gs.userConfigsMu.RLock()
	defer gs.userConfigsMu.RUnlock()
	return append([]configstoreTables.TableAllowedModelConfig(nil), gs.userConfigsByUserID[userID]...)
}

// GetUserProviderAccessPolicy returns the aggregated provider policy for a user.
func (gs *LocalGovernanceStore) GetUserProviderAccessPolicy(userID string) *configstoreTables.ProviderAccessPolicyRT {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil
	}
	gs.userProviderAccessMu.RLock()
	defer gs.userProviderAccessMu.RUnlock()
	return configstore.AggregateProviderAccess(gs.userProviderAccessByUserID[userID])
}

// CheckAccountHierarchyBudgetUsage checks account-scoped BudgetUsage rows for the account
// owned by orgID and each of its ancestors. Organizations without an account skip the check.
func (gs *LocalGovernanceStore) CheckAccountHierarchyBudgetUsage(ctx context.Context, orgID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	orgID = strings.TrimSpace(orgID)
	if orgID == "" {
		return DecisionAllow, nil
	}
	accountIDs, unique := gs.accountHierarchyIDs(orgID)
	if !unique {
		return DecisionAccountAmbiguous, fmt.Errorf("multiple accounts for organization %s", orgID)
	}
	for _, accountID := range accountIDs {
		decision, err := gs.CheckAccountBudgetUsage(ctx, accountID, request, baselines)
		if err != nil || decision != DecisionAllow {
			return decision, err
		}
	}
	return DecisionAllow, nil
}

const approvedWalletStatusID = "fe07e71d-cba4-4316-9c7c-4935c3adec34"

// CheckPrepaidWallet requires an eligible wallet on the leaf billing account. A prepaid
// account is also rejected when that wallet has no remaining funds. An organization with
// no account is rejected here as well, so a missing account cannot skip the wallet check.
func (gs *LocalGovernanceStore) CheckPrepaidWallet(ctx context.Context, orgID string, serviceID string) (Decision, error) {
	orgID = strings.TrimSpace(orgID)
	if orgID == "" {
		return DecisionAllow, nil
	}
	accountIDs, unique := gs.accountHierarchyIDs(orgID)
	if !unique {
		return DecisionAccountAmbiguous, fmt.Errorf("multiple accounts for organization %s", orgID)
	}
	if len(accountIDs) == 0 {
		return DecisionMissingAccount, fmt.Errorf("no billing account for organization %s", orgID)
	}
	leafAccount := gs.loadAccount(accountIDs[0])
	if leafAccount == nil {
		return DecisionMissingAccount, fmt.Errorf(
			"billing account %s for organization %s could not be loaded", accountIDs[0], orgID)
	}
	wallet := gs.pickWalletForAccount(accountIDs[0], strings.TrimSpace(serviceID))
	if wallet == nil {
		return DecisionWalletInsufficient, fmt.Errorf("account %s has no eligible wallet", accountIDs[0])
	}
	if leafAccount.IsPrepaid && walletFunds(wallet) <= 0 {
		return DecisionWalletInsufficient, fmt.Errorf("prepaid account %s wallet has no remaining funds", accountIDs[0])
	}
	return DecisionAllow, nil
}

// ResolvePrepaidWallet resolves the account and wallet the same way rating does for a usage event.
func (gs *LocalGovernanceStore) ResolvePrepaidWallet(orgID string, serviceID string) (string, string, bool, error) {
	orgID = strings.TrimSpace(orgID)
	accountIDs, unique := gs.accountHierarchyIDs(orgID)
	if !unique {
		return "", "", false, fmt.Errorf("multiple accounts for organization %s", orgID)
	}
	if len(accountIDs) == 0 {
		return "", "", false, fmt.Errorf("no billing account for organization %s", orgID)
	}
	leafAccount := gs.loadAccount(accountIDs[0])
	if leafAccount == nil {
		return "", "", false, fmt.Errorf("billing account %s for organization %s could not be loaded", accountIDs[0], orgID)
	}
	if !leafAccount.IsPrepaid {
		return "", "", false, nil
	}
	wallet := gs.pickWalletForAccount(leafAccount.ID, strings.TrimSpace(serviceID))
	if wallet == nil {
		return "", "", false, fmt.Errorf("account %s has no eligible wallet", leafAccount.ID)
	}
	return leafAccount.ID, wallet.ID, true, nil
}

func (gs *LocalGovernanceStore) pickWalletForAccount(accountID, serviceID string) *configstoreTables.TableWallet {
	candidates := gs.walletsForAccount(accountID)
	if len(candidates) == 0 {
		return nil
	}
	if serviceID != "" {
		for _, wallet := range candidates {
			if wallet != nil && wallet.ServiceID != nil && strings.TrimSpace(*wallet.ServiceID) == serviceID {
				return wallet
			}
		}
	}
	for _, wallet := range candidates {
		if wallet != nil && (wallet.ServiceID == nil || strings.TrimSpace(*wallet.ServiceID) == "") {
			return wallet
		}
	}
	return nil
}

func (gs *LocalGovernanceStore) walletsForAccount(accountID string) []*configstoreTables.TableWallet {
	gs.walletsMu.RLock()
	defer gs.walletsMu.RUnlock()
	return gs.walletsByAccountID[accountID]
}

func (gs *LocalGovernanceStore) reindexWalletsByAccount() {
	index := make(map[string][]*configstoreTables.TableWallet)
	gs.wallets.Range(func(_, value interface{}) bool {
		wallet, ok := value.(*configstoreTables.TableWallet)
		if !ok || wallet == nil || !walletEligibleForPrepaidCheck(wallet) {
			return true
		}
		if wallet.AccountID == nil {
			return true
		}
		accountID := strings.TrimSpace(*wallet.AccountID)
		if accountID == "" {
			return true
		}
		index[accountID] = append(index[accountID], wallet)
		return true
	})
	// Rating takes the first match in wallet id order, so an account with several matching wallets
	// must be read in that order here too.
	for _, accountWallets := range index {
		sort.Slice(accountWallets, func(i, j int) bool { return accountWallets[i].ID < accountWallets[j].ID })
	}
	gs.walletsMu.Lock()
	gs.walletsByAccountID = index
	gs.walletsMu.Unlock()
}

func walletEligibleForPrepaidCheck(wallet *configstoreTables.TableWallet) bool {
	if wallet == nil {
		return false
	}
	if wallet.IsActive == nil || !*wallet.IsActive {
		return false
	}
	if wallet.ApprovalStatus == nil || strings.TrimSpace(*wallet.ApprovalStatus) != approvedWalletStatusID {
		return false
	}
	return true
}

func walletFunds(wallet *configstoreTables.TableWallet) float64 {
	if wallet == nil {
		return 0
	}
	if wallet.AvailableBalance != nil {
		return *wallet.AvailableBalance
	}
	return wallet.Balance
}

// CheckAccountBudgetUsage checks BudgetUsage rows owned by account_id.
// Empty accountID skips the check (DecisionAllow).
func (gs *LocalGovernanceStore) CheckAccountBudgetUsage(ctx context.Context, accountID string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if accountID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("Account:"+accountID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.AccountID != nil && *u.AccountID == accountID
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// CheckContractBudgetUsage checks BudgetUsage rows owned by contract_id.
// Empty contractID skips the check (DecisionAllow).
func (gs *LocalGovernanceStore) CheckContractBudgetUsage(ctx context.Context, contractID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if contractID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("Contract:"+contractID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.ContractID != nil && *u.ContractID == contractID && budgetAppliesToAccounts(u, accountIDs)
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// CheckUserBudgetUsage checks BudgetUsage rows owned by user_id.
// Empty userID skips the check (DecisionAllow).
func (gs *LocalGovernanceStore) CheckUserBudgetUsage(ctx context.Context, userID string, accountIDs []string, request *EvaluationRequest, baselines map[string]float64) (Decision, error) {
	if userID == "" {
		return DecisionAllow, nil
	}
	entityWise := gs.collectBudgetUsagesByOwnerFK("User:"+userID, func(u *configstoreTables.TableBudgetUsage) bool {
		return u.UserID != nil && *u.UserID == userID && budgetAppliesToAccounts(u, accountIDs)
	})
	if len(entityWise) == 0 {
		return DecisionAllow, nil
	}
	return gs.CheckBudgetUsage(ctx, entityWise, baselines)
}

// CheckModelRateLimit checks model-level rate limits and returns evaluation result if violated
func (gs *LocalGovernanceStore) CheckModelRateLimit(ctx context.Context, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	// This is to prevent nil pointer dereference
	if tokensBaselines == nil {
		tokensBaselines = map[string]int64{}
	}
	if requestsBaselines == nil {
		requestsBaselines = map[string]int64{}
	}
	// Extract model and provider from request
	var model string
	var provider *schemas.ModelProvider
	if request != nil {
		model = request.Model
		if request.Provider != "" {
			provider = &request.Provider
		}
	}
	// Collect model configs to check: model+provider (if exists) AND model-only (if exists)
	entityWiseRateLimits := make(EntityWiseRateLimits)
	// Check model+provider config first (more specific) - if provider is provided
	if provider != nil {
		key := fmt.Sprintf("%s:%s", model, string(*provider))
		if value, exists := gs.modelConfigs.Load(key); exists && value != nil {
			if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil && len(mc.RateLimits) > 0 {
				if rateLimits := loadLiveRateLimits(gs, ctx, mc.RateLimits); len(rateLimits) > 0 {
					entityWiseRateLimits[fmt.Sprintf("Model:%s:Provider:%s", model, string(*provider))] = rateLimits
				}
			}
		}
	}
	// Always check model-only config (if exists) - regardless of whether model+provider config exists
	// Uses findModelOnlyConfig for cross-provider model name normalization
	if mc, configKey := gs.findModelOnlyConfig(ctx, model); mc != nil && len(mc.RateLimits) > 0 {
		if rateLimits := loadLiveRateLimits(gs, ctx, mc.RateLimits); len(rateLimits) > 0 {
			entityWiseRateLimits[fmt.Sprintf("Model:%s", configKey)] = rateLimits
		}
	}
	return gs.CheckRateLimit(ctx, entityWiseRateLimits, tokensBaselines, requestsBaselines)
}

// CheckUserRateLimit checks if user's rate limit allows the request (enterprise-only)
// Community build: silent no-op so user-governance absence never silently denies requests.
func (gs *LocalGovernanceStore) CheckUserRateLimit(ctx context.Context, userID string, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	return DecisionAllow, nil
}

// CheckVirtualKeyRateLimit checks a virtual key  rate limit and returns evaluation result if violated (true if violated, false if not)
func (gs *LocalGovernanceStore) CheckVirtualKeyRateLimit(ctx context.Context, vk *configstoreTables.TableVirtualKey, request *EvaluationRequest, tokensBaselines map[string]int64, requestsBaselines map[string]int64) (Decision, error) {
	// Extract provider from request
	var provider schemas.ModelProvider
	if request != nil {
		provider = request.Provider
	}
	// Collect rate limits and their names from the hierarchy
	entityWiseRateLimits := gs.collectRateLimitsFromHierarchy(ctx, vk, provider)
	// This is to prevent nil pointer dereference
	if tokensBaselines == nil {
		tokensBaselines = map[string]int64{}
	}
	if requestsBaselines == nil {
		requestsBaselines = map[string]int64{}
	}
	return gs.CheckRateLimit(ctx, entityWiseRateLimits, tokensBaselines, requestsBaselines)
}

// UpdateVirtualKeyBudgetUsageInMemory performs atomic budget updates across the hierarchy (both in memory and in database)
func (gs *LocalGovernanceStore) UpdateVirtualKeyBudgetUsageInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, cost float64) error {
	if vk == nil {
		return fmt.Errorf("virtual key cannot be nil")
	}
	// Collect budget IDs using fast in-memory lookup instead of DB queries
	budgetIDs := gs.collectBudgetIDsFromMemory(ctx, vk, provider)
	for _, budgetID := range budgetIDs {
		if err := gs.BumpBudgetUsage(ctx, budgetID, cost); err != nil {
			return err
		}
	}
	return nil
}

// UpdateProviderAndModelBudgetUsageInMemory performs atomic budget updates for both provider-level and model-level configs (in memory)
func (gs *LocalGovernanceStore) UpdateProviderAndModelBudgetUsageInMemory(ctx context.Context, model string, provider schemas.ModelProvider, cost float64) error {
	// 1. Update provider-level budget (if provider is set)
	if provider != "" {
		providerKey := string(provider)
		if value, exists := gs.providers.Load(providerKey); exists && value != nil {
			if providerTable, ok := value.(*configstoreTables.TableProvider); ok && providerTable != nil {
				if err := bumpBudgetSlice(ctx, gs, providerTable.Budgets, cost); err != nil {
					return err
				}
			}
		}
	}

	// 2. Update model-level budgets
	// Check model+provider config first (more specific) - if provider is provided
	if provider != "" {
		key := fmt.Sprintf("%s:%s", model, string(provider))
		if value, exists := gs.modelConfigs.Load(key); exists && value != nil {
			if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
				if err := bumpBudgetSlice(ctx, gs, mc.Budgets, cost); err != nil {
					return err
				}
			}
		}
	}

	// Always check model-only config (if exists) - regardless of whether model+provider config exists
	// Uses findModelOnlyConfig for cross-provider model name normalization
	if mc, _ := gs.findModelOnlyConfig(ctx, model); mc != nil {
		if err := bumpBudgetSlice(ctx, gs, mc.Budgets, cost); err != nil {
			return err
		}
	}

	return nil
}

// UpdateUserBudgetUsageInMemory updates user's budget usage in memory (enterprise-only)
// Community build: silent no-op to avoid per-request error spam when a userID is set.
func (gs *LocalGovernanceStore) UpdateUserBudgetUsageInMemory(ctx context.Context, userID string, cost float64) error {
	return nil
}

// UpdateProviderAndModelRateLimitUsageInMemory updates rate limit counters for both provider-level and model-level rate limits.
func (gs *LocalGovernanceStore) UpdateProviderAndModelRateLimitUsageInMemory(ctx context.Context, model string, provider schemas.ModelProvider, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error {
	// 1. Update provider-level rate limit (if provider is set)
	if provider != "" {
		providerKey := string(provider)
		if value, exists := gs.providers.Load(providerKey); exists && value != nil {
			if providerTable, ok := value.(*configstoreTables.TableProvider); ok && providerTable != nil {
				if err := bumpRateLimitSlice(ctx, gs, providerTable.RateLimits, tokensUsed, shouldUpdateTokens, shouldUpdateRequests); err != nil {
					return err
				}
			}
		}
	}

	// 2. Update model-level rate limits
	// Check model+provider config first (more specific) - if provider is provided
	if provider != "" {
		key := fmt.Sprintf("%s:%s", model, string(provider))
		if value, exists := gs.modelConfigs.Load(key); exists && value != nil {
			if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
				if err := bumpRateLimitSlice(ctx, gs, mc.RateLimits, tokensUsed, shouldUpdateTokens, shouldUpdateRequests); err != nil {
					return err
				}
			}
		}
	}

	// Always check model-only config (if exists) - regardless of whether model+provider config exists
	// Uses findModelOnlyConfig for cross-provider model name normalization
	if mc, _ := gs.findModelOnlyConfig(ctx, model); mc != nil {
		if err := bumpRateLimitSlice(ctx, gs, mc.RateLimits, tokensUsed, shouldUpdateTokens, shouldUpdateRequests); err != nil {
			return err
		}
	}

	return nil
}

// UpdateVirtualKeyRateLimitUsageInMemory updates rate limit counters for VK-level rate limits.
func (gs *LocalGovernanceStore) UpdateVirtualKeyRateLimitUsageInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error {
	if vk == nil {
		return fmt.Errorf("virtual key cannot be nil")
	}
	// Collect rate limit IDs using fast in-memory lookup instead of DB queries
	rateLimitIDs := gs.collectRateLimitIDsFromMemory(ctx, vk, provider)
	for _, rateLimitID := range rateLimitIDs {
		if err := gs.BumpRateLimitUsage(ctx, rateLimitID, tokensUsed, shouldUpdateTokens, shouldUpdateRequests); err != nil {
			return err
		}
	}
	return nil
}

// UpdateUserRateLimitUsageInMemory updates user's rate limit usage in memory (enterprise-only)
// Community build: silent no-op to avoid per-request error spam when a userID is set.
func (gs *LocalGovernanceStore) UpdateUserRateLimitUsageInMemory(ctx context.Context, userID string, tokensUsed int64, shouldUpdateTokens bool, shouldUpdateRequests bool) error {
	return nil
}

// ResetExpiredBudgetsInMemory checks and resets budgets that have exceeded their reset duration.
// Decision of whether to reset is computed per-budget from the snapshot observed via Range; the
// actual CAS is delegated to ResetBudgetAt, which skips already-reset snapshots and never drops
// a concurrent usage increment.
func (gs *LocalGovernanceStore) ResetExpiredBudgetsInMemory(ctx context.Context) []BudgetResetSnapshot {
	now := time.Now()
	var snapshots []BudgetResetSnapshot
	gs.budgets.Range(func(key, value any) bool {
		budget, ok := value.(*configstoreTables.TableBudget)
		if !ok || budget == nil {
			return true
		}
		calendarAligned := budget.IsCalendarAligned &&
			configstoreTables.IsCalendarAlignableDuration(budget.ResetDuration)
		var shouldReset bool
		var newLastReset time.Time
		if calendarAligned {
			currentPeriodStart := configstoreTables.GetCalendarPeriodStart(budget.ResetDuration, now)
			if currentPeriodStart.After(budget.LastReset) {
				shouldReset = true
				newLastReset = currentPeriodStart
			}
		} else {
			duration, err := configstoreTables.ParseDuration(budget.ResetDuration)
			if err != nil {
				gs.logger.Error("invalid budget reset duration %s: %v", budget.ResetDuration, err)
				return true
			}
			if now.Sub(budget.LastReset) >= duration {
				shouldReset = true
				newLastReset = now
			}
		}
		if !shouldReset {
			return true
		}
		prevUsage := budget.CurrentUsage
		prevLastReset := budget.LastReset
		resetBudget, ok := gs.ResetBudgetAt(ctx, budget.ID, newLastReset)
		if !ok {
			// Another resetter got there first, or a concurrent usage update
			// already advanced LastReset past ours; nothing to do.
			return true
		}
		gs.LastDBUsagesBudgetsMu.Lock()
		gs.LastDBUsagesBudgets[resetBudget.ID] = 0
		gs.LastDBUsagesBudgetsMu.Unlock()
		snapshots = append(snapshots, BudgetResetSnapshot{
			Budget:        resetBudget,
			PrevUsage:     prevUsage,
			PrevLastReset: prevLastReset,
		})
		gs.updateBudgetReferences(ctx, resetBudget)
		gs.logger.Debug(fmt.Sprintf("Reset budget %s (was %.2f, reset to 0)",
			resetBudget.ID, prevUsage))
		return true
	})
	return snapshots
}

// ResetExpiredBudgetUsagesInMemory zeroes the cached spend of every BudgetUsage row whose reset
// window has elapsed and returns a snapshot per row so the caller can persist the reset and its
// ledger entry. Rows without a reset duration never expire.
func (gs *LocalGovernanceStore) ResetExpiredBudgetUsagesInMemory(ctx context.Context) []BudgetUsageResetSnapshot {
	now := time.Now()
	var snapshots []BudgetUsageResetSnapshot
	gs.budgetUsages.Range(func(key, value any) bool {
		usage, ok := value.(*configstoreTables.TableBudgetUsage)
		if !ok || usage == nil {
			return true
		}
		if !isBudgetUsagePeriodExpired(usage, now) {
			return true
		}
		reset := *usage
		reset.CurrentUsage = 0
		// Microsecond precision matches timestamptz so every node builds the same alert period key.
		resetAt := now.UTC().Truncate(time.Microsecond)
		reset.LastReset = &resetAt
		gs.budgetUsages.Store(usage.ID, &reset)
		snapshots = append(snapshots, BudgetUsageResetSnapshot{
			Usage:         &reset,
			PrevUsage:     usage.CurrentUsage,
			PrevLastReset: budgetUsagePeriodStart(usage),
		})
		gs.logger.Debug(fmt.Sprintf("Reset budget usage %s (was %.2f, reset to 0)",
			usage.ID, usage.CurrentUsage))
		return true
	})
	return snapshots
}

// ResetExpiredBudgetUsages persists BudgetUsage resets (none for a tenant on Redis balances) and appends a budgetusage_ledger row for
// each completed period. The UPDATE is guarded on last_reset so that when several gateway nodes
// detect the same expiry only one of them writes the ledger entry.
func (gs *LocalGovernanceStore) ResetExpiredBudgetUsages(ctx context.Context, snapshots []BudgetUsageResetSnapshot) error {
	if len(snapshots) == 0 || gs.configStore == nil {
		return nil
	}
	if gs.redisBalances.Load() {
		// MPilot rating resets the period in Redis with the first charge after it ends, and the
		// balance engine writes the Postgres row and the ledger entry. The in-memory reset above
		// only keeps this node from enforcing an expired period's spend.
		return nil
	}
	if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
		now := time.Now()
		hasLedgerTable := tx.Migrator().HasTable(&configstoreTables.TableBudgetUsageLedger{})
		for _, snap := range snapshots {
			usage := snap.Usage
			if usage == nil || usage.LastReset == nil {
				continue
			}
			result := tx.WithContext(ctx).
				Session(&gorm.Session{SkipHooks: true}).
				Model(&configstoreTables.TableBudgetUsage{}).
				Where("id = ? AND (last_reset IS NULL OR last_reset < ?)", usage.ID, *usage.LastReset).
				Updates(map[string]interface{}{
					"current_usage": 0,
					"last_reset":    *usage.LastReset,
				})
			if result.Error != nil {
				return fmt.Errorf("failed to reset budget usage %s: %w", usage.ID, result.Error)
			}
			if result.RowsAffected == 0 {
				// Another node already closed this period; it owns the ledger entry.
				continue
			}
			if !hasLedgerTable {
				continue
			}
			ledgerEntry := configstoreTables.TableBudgetUsageLedger{
				ID:            uuid.NewString(),
				BudgetID:      usage.ID,
				Usage:         snap.PrevUsage,
				MaxLimit:      usage.MaxLimit,
				ResetDuration: usage.ResetDuration,
				PeriodStart:   snap.PrevLastReset,
				PeriodEnd:     *usage.LastReset,
				CreatedAt:     now,
			}
			if err := tx.WithContext(ctx).Create(&ledgerEntry).Error; err != nil {
				return fmt.Errorf("failed to insert budget usage ledger for budget usage %s: %w", usage.ID, err)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("failed to persist budget usage resets to database: %w", err)
	}
	return nil
}

// ResetExpiredRateLimitsInMemory performs background reset of expired rate limits for both provider-level and VK-level.
// Decision of whether each counter needs resetting is computed per-rate-limit from the snapshot observed via Range;
// the actual CAS is delegated to ResetRateLimitAt, which skips already-reset snapshots and never drops a concurrent
// increment.
func (gs *LocalGovernanceStore) ResetExpiredRateLimitsInMemory(ctx context.Context) []*configstoreTables.TableRateLimit {
	now := time.Now()
	var resetRateLimits []*configstoreTables.TableRateLimit
	// resolvePeriodStart returns the next LastReset target for a counter whose
	// reset-duration setting is resetDuration and whose current LastReset is
	// lastReset. Returns nil when no reset is due (or the duration is invalid).
	resolvePeriodStart := func(resetDuration *string, calendarAligned bool, lastReset time.Time) *time.Time {
		if resetDuration == nil {
			return nil
		}
		if calendarAligned && configstoreTables.IsCalendarAlignableDuration(*resetDuration) {
			period := configstoreTables.GetCalendarPeriodStart(*resetDuration, now)
			if period.After(lastReset) {
				return &period
			}
			return nil
		}
		duration, err := configstoreTables.ParseDuration(*resetDuration)
		if err != nil {
			gs.logger.Error("invalid rate limit reset duration %s: %v", *resetDuration, err)
			return nil
		}
		if now.Sub(lastReset) >= duration {
			t := now
			return &t
		}
		return nil
	}
	gs.rateLimits.Range(func(key, value any) bool {
		rateLimit, ok := value.(*configstoreTables.TableRateLimit)
		if !ok || rateLimit == nil {
			return true
		}
		calendarAligned := rateLimit.IsCalendarAligned
		tokenNewLastReset := resolvePeriodStart(rateLimit.TokenResetDuration, calendarAligned, rateLimit.TokenLastReset)
		requestNewLastReset := resolvePeriodStart(rateLimit.RequestResetDuration, calendarAligned, rateLimit.RequestLastReset)
		if tokenNewLastReset == nil && requestNewLastReset == nil {
			return true
		}
		resetRateLimit, ok := gs.ResetRateLimitAt(ctx, rateLimit.ID, tokenNewLastReset, requestNewLastReset)
		if !ok {
			return true
		}
		// Clear DB-baseline markers only for the counters we actually reset in
		// this call. Baseline locks stay independent of the primary sync.Map
		// CAS — they guard a separate map whose values just need consistency,
		// not atomicity with the counter mutation.
		if tokenNewLastReset != nil {
			gs.LastDBUsagesRateLimitsTokensMu.Lock()
			gs.LastDBUsagesTokensRateLimits[resetRateLimit.ID] = 0
			gs.LastDBUsagesRateLimitsTokensMu.Unlock()
		}
		if requestNewLastReset != nil {
			gs.LastDBUsagesRateLimitsRequestsMu.Lock()
			gs.LastDBUsagesRequestsRateLimits[resetRateLimit.ID] = 0
			gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
		}
		resetRateLimits = append(resetRateLimits, resetRateLimit)
		gs.updateRateLimitReferences(ctx, resetRateLimit)
		return true
	})
	return resetRateLimits
}

// ResetExpiredBudgets persists budget resets to the database and writes a ledger
// entry for each reset capturing the completed period's usage.
func (gs *LocalGovernanceStore) ResetExpiredBudgets(ctx context.Context, snapshots []BudgetResetSnapshot) error {
	if len(snapshots) > 0 && gs.configStore != nil {
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			now := time.Now()
			for _, snap := range snapshots {
				budget := snap.Budget
				result := tx.WithContext(ctx).
					Session(&gorm.Session{SkipHooks: true}).
					Model(&configstoreTables.TableBudget{}).
					Where("id = ?", budget.ID).
					Updates(map[string]interface{}{
						"current_usage": budget.CurrentUsage,
						"last_reset":    budget.LastReset,
					})
				if result.Error != nil {
					return fmt.Errorf("failed to reset budget %s: %w", budget.ID, result.Error)
				}

				ledgerEntry := configstoreTables.TableBudgetLedger{
					ID:            uuid.NewString(),
					BudgetID:      budget.ID,
					Usage:         snap.PrevUsage,
					MaxLimit:      budget.MaxLimit,
					ResetDuration: budget.ResetDuration,
					PeriodStart:   snap.PrevLastReset,
					PeriodEnd:     budget.LastReset,
					CreatedAt:     now,
				}
				if err := tx.WithContext(ctx).Create(&ledgerEntry).Error; err != nil {
					return fmt.Errorf("failed to insert budget ledger for budget %s: %w", budget.ID, err)
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("failed to persist budget resets to database: %w", err)
		}
	}

	return nil
}

// ResetExpiredRateLimits performs background reset of expired rate limits for both provider-level and VK-level in database
func (gs *LocalGovernanceStore) ResetExpiredRateLimits(ctx context.Context, resetRateLimits []*configstoreTables.TableRateLimit) error {
	if len(resetRateLimits) > 0 && gs.configStore != nil {
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			for _, rateLimit := range resetRateLimits {
				// Build update map with only the fields that were reset
				updates := make(map[string]interface{})

				// Check which fields were reset by comparing with current values
				if rateLimit.TokenCurrentUsage == 0 && rateLimit.TokenResetDuration != nil {
					updates["token_current_usage"] = 0
					updates["token_last_reset"] = rateLimit.TokenLastReset
				}
				if rateLimit.RequestCurrentUsage == 0 && rateLimit.RequestResetDuration != nil {
					updates["request_current_usage"] = 0
					updates["request_last_reset"] = rateLimit.RequestLastReset
				}

				if len(updates) > 0 {
					// Direct UPDATE only resets usage and last_reset fields
					// This prevents overwriting max_limit or reset_duration that may have been changed by other nodes/requests
					result := tx.WithContext(ctx).
						Session(&gorm.Session{SkipHooks: true}).
						Model(&configstoreTables.TableRateLimit{}).
						Where("id = ?", rateLimit.ID).
						Updates(updates)

					if result.Error != nil {
						return fmt.Errorf("failed to reset rate limit %s: %w", rateLimit.ID, result.Error)
					}
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("failed to persist rate limit resets to database: %w", err)
		}
	}
	return nil
}

// DumpRateLimits dumps all rate limits to the database
func (gs *LocalGovernanceStore) DumpRateLimits(ctx context.Context, tokenBaselines map[string]int64, requestBaselines map[string]int64) error {
	if gs.configStore == nil {
		return nil
	}
	// This is to prevent nil pointer dereference
	if tokenBaselines == nil {
		tokenBaselines = map[string]int64{}
	}
	if requestBaselines == nil {
		requestBaselines = map[string]int64{}
	}
	// Range over ALL rate limits in memory (mirrors DumpBudgets pattern).
	// This covers rate limits from every source: virtual keys, model configs,
	// providers, teams, customers, AND access profiles — whose IDs were
	// previously missing, causing AP rate-limit usage to never reach the DB.
	type rateLimitUpdate struct {
		ID                  string
		TokenCurrentUsage   int64
		RequestCurrentUsage int64
	}
	var rateLimitUpdates []rateLimitUpdate
	gs.rateLimits.Range(func(key, value interface{}) bool {
		rateLimit, ok := value.(*configstoreTables.TableRateLimit)
		if !ok || rateLimit == nil {
			return true
		}
		update := rateLimitUpdate{
			ID:                  rateLimit.ID,
			TokenCurrentUsage:   rateLimit.TokenCurrentUsage,
			RequestCurrentUsage: rateLimit.RequestCurrentUsage,
		}
		if tokenBaseline, exists := tokenBaselines[rateLimit.ID]; exists {
			update.TokenCurrentUsage += tokenBaseline
		}
		if requestBaseline, exists := requestBaselines[rateLimit.ID]; exists {
			update.RequestCurrentUsage += requestBaseline
		}
		rateLimitUpdates = append(rateLimitUpdates, update)
		return true
	})
	sort.Slice(rateLimitUpdates, func(i, j int) bool {
		return rateLimitUpdates[i].ID < rateLimitUpdates[j].ID
	})

	// Save all updated rate limits to database using direct UPDATE to avoid overwriting config fields
	if len(rateLimitUpdates) > 0 && gs.configStore != nil {
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			for _, update := range rateLimitUpdates {
				// Direct UPDATE only updates usage fields
				// This prevents overwriting max_limit or reset_duration that may have been changed by other nodes/requests
				result := tx.WithContext(ctx).
					Session(&gorm.Session{SkipHooks: true}).
					Model(&configstoreTables.TableRateLimit{}).
					Where("id = ?", update.ID).
					Updates(map[string]interface{}{
						"token_current_usage":   update.TokenCurrentUsage,
						"request_current_usage": update.RequestCurrentUsage,
					})

				if result.Error != nil {
					return fmt.Errorf("failed to dump rate limit %s: %w", update.ID, result.Error)
				}
			}
			return nil
		}); err != nil {
			// Check if error is a deadlock (SQLSTATE 40P01 for PostgreSQL, 1213 for MySQL)
			errStr := err.Error()
			isDeadlock := strings.Contains(errStr, "deadlock") ||
				strings.Contains(errStr, "40P01") ||
				strings.Contains(errStr, "1213")

			if isDeadlock {
				// Deadlock means another node is updating the same rows - this is fine!
				// Our usage data will be synced via gossip and written in the next dump cycle
				gs.logger.Debug("Rate limit dump encountered deadlock (another node is updating) - will retry next cycle")
				return nil // Not a real error in multi-node setup
			}
			return fmt.Errorf("failed to dump rate limits to database: %w", err)
		}
	}
	return nil
}

// DumpBudgets dumps all budgets to the database
func (gs *LocalGovernanceStore) DumpBudgets(ctx context.Context, baselines map[string]float64) error {
	if gs.configStore == nil {
		return nil
	}
	// This is to prevent nil pointer dereference
	if baselines == nil {
		baselines = map[string]float64{}
	}
	budgets := make(map[string]*configstoreTables.TableBudget)
	gs.budgets.Range(func(key, value interface{}) bool {
		// Type-safe conversion
		keyStr, keyOk := key.(string)
		budget, budgetOk := value.(*configstoreTables.TableBudget)

		if keyOk && budgetOk && budget != nil {
			budgets[keyStr] = budget // Store budget by ID
		}
		return true // continue iteration
	})
	if len(budgets) > 0 && gs.configStore != nil {
		budgetIDs := make([]string, 0, len(budgets))
		for id := range budgets {
			budgetIDs = append(budgetIDs, id)
		}
		sort.Strings(budgetIDs)
		if err := gs.configStore.ExecuteTransaction(ctx, func(tx *gorm.DB) error {
			// Update each budget atomically using direct UPDATE to avoid deadlocks
			// (SELECT + Save pattern causes deadlocks when multiple instances run concurrently)
			for _, budgetID := range budgetIDs {
				inMemoryBudget := budgets[budgetID]
				// Calculate the new usage value
				newUsage := inMemoryBudget.CurrentUsage
				if baseline, exists := baselines[inMemoryBudget.ID]; exists {
					newUsage += baseline
				}

				// Direct UPDATE avoids read-then-write lock escalation that causes deadlocks
				// Use Session with SkipHooks to avoid triggering BeforeSave hook validation
				result := tx.WithContext(ctx).
					Session(&gorm.Session{SkipHooks: true}).
					Model(&configstoreTables.TableBudget{}).
					Where("id = ?", inMemoryBudget.ID).
					Update("current_usage", newUsage)

				if result.Error != nil {
					return fmt.Errorf("failed to update budget %s: %w", inMemoryBudget.ID, result.Error)
				}
			}
			return nil
		}); err != nil {
			// Check if error is a deadlock (SQLSTATE 40P01 for PostgreSQL, 1213 for MySQL)
			errStr := err.Error()
			isDeadlock := strings.Contains(errStr, "deadlock") ||
				strings.Contains(errStr, "40P01") ||
				strings.Contains(errStr, "1213")

			if isDeadlock {
				// Deadlock means another node is updating the same rows - this is fine!
				// Our usage data will be synced via gossip and written in the next dump cycle
				gs.logger.Debug("Budget dump encountered deadlock (another node is updating) - will retry next cycle")
				return nil // Not a real error in multi-node setup
			}
			return fmt.Errorf("failed to dump budgets to database: %w", err)
		}
	}
	return nil
}

// DATABASE METHODS

// loadFromDatabase loads all governance data from the database into memory
func (gs *LocalGovernanceStore) loadFromDatabase(ctx context.Context) error {
	gs.spendMu.Lock()
	defer gs.spendMu.Unlock()
	readStartedAt := time.Now().UTC()
	// Load organizations for hierarchy walks
	organizations, err := gs.configStore.GetOrganizations(ctx)
	if err != nil {
		return fmt.Errorf("failed to load organizations: %w", err)
	}

	// Load virtual keys with all relationships
	virtualKeys, err := gs.configStore.GetVirtualKeys(ctx)
	if err != nil {
		return fmt.Errorf("failed to load virtual keys: %w", err)
	}

	// Load budgets
	budgets, err := gs.configStore.GetBudgets(ctx)
	if err != nil {
		return fmt.Errorf("failed to load budgets: %w", err)
	}

	// Load billing BudgetUsage rows (service/provider/account/contract/user scopes for PreLLM).
	// Missing table returns empty slice.
	budgetUsages, err := gs.configStore.GetBudgetUsages(ctx)
	if err != nil {
		return fmt.Errorf("failed to load budget usages: %w", err)
	}

	// Load billing accounts for the PreLLM account hierarchy walk. Missing table returns empty slice.
	accounts, err := gs.configStore.GetAccounts(ctx)
	if err != nil {
		return fmt.Errorf("failed to load accounts: %w", err)
	}

	wallets, err := gs.configStore.GetWallets(ctx)
	if err != nil {
		return fmt.Errorf("failed to load wallets: %w", err)
	}

	orgUnits, err := gs.configStore.GetOrgUnits(ctx)
	if err != nil {
		return fmt.Errorf("failed to load org units: %w", err)
	}

	userOrgUnits, err := gs.configStore.GetUserOrgUnits(ctx)
	if err != nil {
		return fmt.Errorf("failed to load user org units: %w", err)
	}

	// Load rate limits
	rateLimits, err := gs.configStore.GetRateLimits(ctx)
	if err != nil {
		return fmt.Errorf("failed to load rate limits: %w", err)
	}

	// Load model configs
	modelConfigs, err := gs.configStore.GetModelConfigs(ctx)
	if err != nil {
		return fmt.Errorf("failed to load model configs: %w", err)
	}

	// Load providers with governance relationships (similar to GetModelConfigs)
	providers, err := gs.configStore.GetProviders(ctx)
	if err != nil {
		return fmt.Errorf("failed to load providers: %w", err)
	}

	configModels, err := gs.configStore.GetConfigModels(ctx)
	if err != nil {
		return fmt.Errorf("failed to load config models: %w", err)
	}

	// Load routing rules
	routingRules, err := gs.configStore.GetRoutingRules(ctx)
	if err != nil {
		return fmt.Errorf("failed to load routing rules: %w", err)
	}

	// Load org-level allowed model configs (scope_org_id set, virtual_key_id null).
	// These are loaded once and attached to VKs during rebuildInMemoryStructures.
	orgAllowedModelConfigs, err := gs.configStore.GetOrgAllowedModelConfigs(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load org allowed model configs: %w", err)
	}

	orgProviderAccess, err := gs.configStore.GetOrgProviderAccess(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load org provider access: %w", err)
	}

	orgUnitAllowedModelConfigs, err := gs.configStore.GetOrgUnitAllowedModelConfigs(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load org-unit allowed model configs: %w", err)
	}

	orgUnitProviderAccess, err := gs.configStore.GetOrgUnitProviderAccess(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load org-unit provider access: %w", err)
	}

	userAllowedModelConfigs, err := gs.configStore.GetUserAllowedModelConfigs(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load user allowed model configs: %w", err)
	}

	userProviderAccess, err := gs.configStore.GetUserProviderAccess(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to load user provider access: %w", err)
	}

	// Rebuild in-memory structures (lock-free)
	gs.rebuildInMemoryStructures(ctx, organizations, virtualKeys, budgets, budgetUsages, accounts, wallets, orgUnits, userOrgUnits, rateLimits, modelConfigs, providers, configModels, routingRules, orgAllowedModelConfigs, orgProviderAccess, orgUnitAllowedModelConfigs, orgUnitProviderAccess, userAllowedModelConfigs, userProviderAccess, false)
	gs.loadModelCards(ctx)

	alertThresholds, err := gs.configStore.GetAlertThresholds(ctx)
	if err != nil {
		return fmt.Errorf("failed to load alert thresholds: %w", err)
	}
	alertNotifications, err := gs.configStore.GetAlertNotifications(ctx)
	if err != nil {
		return fmt.Errorf("failed to load alert notifications: %w", err)
	}
	gs.replaceAlertCache(alertThresholds, alertNotifications)
	gs.spendWatermark = readStartedAt

	gs.refreshMu.Lock()
	gs.lastRefreshAt = time.Now().UTC()
	gs.refreshMu.Unlock()

	return nil
}

// RefreshBudgetUsagesFromDatabase reads BudgetUsage spend back from the tenant
// database. MPilot Rating prices each request and writes current_usage there;
// the gateway never adds spend itself, so this is how budget enforcement sees
// it. Only rows changed since the last read are fetched (one small query),
// with RefreshOverlap to tolerate clock skew. With no watermark yet it does
// one full read. It touches nothing but the BudgetUsage map.
func (gs *LocalGovernanceStore) RefreshBudgetUsagesFromDatabase(ctx context.Context) error {
	if gs.configStore == nil {
		return nil
	}
	gs.spendMu.Lock()
	defer gs.spendMu.Unlock()

	readStartedAt := time.Now().UTC()
	if gs.spendWatermark.IsZero() {
		usages, err := gs.configStore.GetBudgetUsages(ctx)
		if err != nil {
			return err
		}
		before := syncMapContents(&gs.budgetUsages)
		for i := range usages {
			gs.SyncBudgetUsageFromDatabase(ctx, usages[i].ID, &usages[i])
		}
		sweepStaleSyncMap(&gs.budgetUsages, before)
		gs.spendWatermark = readStartedAt
		return nil
	}

	since := configstore.NormalizeRefreshSince(gs.spendWatermark).Add(-configstore.RefreshOverlap)
	usages, err := gs.configStore.GetBudgetUsagesChangedSince(ctx, since)
	if err != nil {
		return err
	}
	for i := range usages {
		usage := &usages[i]
		if usage.Deleted {
			gs.DeleteBudgetUsage(ctx, usage.ID)
			continue
		}
		gs.SyncBudgetUsageFromDatabase(ctx, usage.ID, usage)
	}
	gs.spendWatermark = readStartedAt
	return nil
}

func (gs *LocalGovernanceStore) applyGovernanceRefreshDelta(ctx context.Context, delta *configstore.GovernanceRefreshDelta) {
	if delta == nil {
		return
	}

	for i := range delta.Organizations {
		org := &delta.Organizations[i]
		if org.Deleted {
			gs.organizations.Delete(org.ID)
			continue
		}
		gs.organizations.Store(org.ID, org)
	}

	for i := range delta.Budgets {
		budget := &delta.Budgets[i]
		if budget.Deleted {
			gs.DeleteBudget(ctx, budget.ID)
			continue
		}
		// Spend lives in budgetusage__m; governance budgets are config-only for the gateway,
		// so DB values (including current_usage) are authoritative.
		gs.SyncBudgetFromDatabase(ctx, budget.ID, budget)
	}

	for i := range delta.BudgetUsages {
		usage := &delta.BudgetUsages[i]
		if usage.Deleted {
			gs.DeleteBudgetUsage(ctx, usage.ID)
			continue
		}
		// MPilot Rating owns BudgetUsage.current_usage — apply DB values.
		gs.SyncBudgetUsageFromDatabase(ctx, usage.ID, usage)
	}

	if len(delta.Accounts) > 0 {
		for i := range delta.Accounts {
			account := &delta.Accounts[i]
			if account.Deleted {
				gs.accounts.Delete(account.ID)
				continue
			}
			gs.accounts.Store(account.ID, account)
		}
		gs.reindexAccountsByCustomerOrg()
	}

	if len(delta.Wallets) > 0 {
		for i := range delta.Wallets {
			wallet := &delta.Wallets[i]
			if wallet.Deleted {
				gs.wallets.Delete(wallet.ID)
				continue
			}
			clone := *wallet
			gs.wallets.Store(wallet.ID, &clone)
		}
		gs.reindexWalletsByAccount()
	}

	if len(delta.AlertThresholds) > 0 {
		gs.applyAlertThresholdDelta(delta.AlertThresholds)
	}

	if len(delta.OrgUnits) > 0 {
		for i := range delta.OrgUnits {
			orgUnit := &delta.OrgUnits[i]
			if orgUnit.Deleted {
				gs.orgUnits.Delete(orgUnit.ID)
				continue
			}
			clone := *orgUnit
			gs.orgUnits.Store(orgUnit.ID, &clone)
		}
	}

	if len(delta.UserOrgUnits) > 0 {
		for i := range delta.UserOrgUnits {
			mapping := &delta.UserOrgUnits[i]
			if mapping.Deleted {
				gs.userOrgUnits.Delete(mapping.ID)
				continue
			}
			clone := *mapping
			gs.userOrgUnits.Store(mapping.ID, &clone)
		}
	}

	for i := range delta.RateLimits {
		rl := &delta.RateLimits[i]
		if rl.Deleted {
			gs.DeleteRateLimit(ctx, rl.ID)
			continue
		}
		gs.UpsertRateLimitConfig(ctx, rl.ID, rl)
	}

	for i := range delta.ModelConfigs {
		mc := &delta.ModelConfigs[i]
		if mc.Deleted {
			gs.DeleteModelConfigInMemory(ctx, mc.ID)
			continue
		}
		gs.UpdateModelConfigInMemory(ctx, mc)
	}

	for i := range delta.ConfigModels {
		gs.upsertConfigModelInMemory(&delta.ConfigModels[i])
	}

	for i := range delta.Providers {
		provider := &delta.Providers[i]
		if provider.Deleted {
			gs.DeleteProviderInMemory(ctx, provider.Name)
			continue
		}
		gs.UpdateProviderInMemory(ctx, provider)
	}

	for i := range delta.VirtualKeys {
		vk := &delta.VirtualKeys[i]
		if vk.Deleted {
			gs.DeleteVirtualKeyInMemory(ctx, vk.ID)
			continue
		}
		gs.UpdateVirtualKeyInMemory(ctx, vk, nil, nil, nil)
	}

	for i := range delta.RoutingRules {
		rule := &delta.RoutingRules[i]
		if rule.Deleted {
			gs.DeleteRoutingRuleInMemory(ctx, rule.ID)
			continue
		}
		_ = gs.UpdateRoutingRuleInMemory(ctx, rule)
	}

	if delta.ReloadOrgAllowedModelConfigs {
		if err := gs.reloadOrgAllowedModelConfigs(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload org allowed model configs: %v", err)
		}
	}

	if delta.ReloadOrgProviderAccess {
		if err := gs.reloadOrgProviderAccess(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload org provider access: %v", err)
		}
	}

	if delta.ReloadOrgUnitAllowedModelConfigs {
		if err := gs.reloadOrgUnitAllowedModelConfigs(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload org-unit allowed model configs: %v", err)
		}
	}

	if delta.ReloadOrgUnitProviderAccess {
		if err := gs.reloadOrgUnitProviderAccess(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload org-unit provider access: %v", err)
		}
	}

	if delta.ReloadUserAllowedModelConfigs {
		if err := gs.reloadUserAllowedModelConfigs(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload user allowed model configs: %v", err)
		}
	}

	if delta.ReloadUserProviderAccess {
		if err := gs.reloadUserProviderAccess(ctx); err != nil {
			gs.logger.Warn("governance refresh: failed to reload user provider access: %v", err)
		}
	}
}

// loadFromConfigMemory loads all governance data from the config's memory into store's memory
func (gs *LocalGovernanceStore) loadFromConfigMemory(ctx context.Context, config *configstore.GovernanceConfig) error {
	if config == nil {
		return fmt.Errorf("governance config is nil")
	}

	organizations := config.Organizations
	budgets := config.Budgets
	virtualKeys := config.VirtualKeys
	rateLimits := config.RateLimits
	modelConfigs := config.ModelConfigs
	providers := config.Providers
	routingRules := config.RoutingRules

	// Hydrate parent entities from ownership columns on budget/rate limit rows.
	attachGovernanceFromReverseFK(budgets, rateLimits, providers, modelConfigs, virtualKeys)

	// Rebuild in-memory structures (lock-free).
	// Org-level allowed model configs and provider access are not available from config.json — pass nil.
	// BudgetUsage and accounts are DB-backed (budgetusage__m / account__m); config.json path has none.
	gs.rebuildInMemoryStructures(ctx, organizations, virtualKeys, budgets, nil, nil, nil, nil, nil, rateLimits, modelConfigs, providers, nil, routingRules, nil, nil, nil, nil, nil, nil, false)

	return nil
}

// syncMapContents copies a sync.Map's current entries.
func syncMapContents(m *sync.Map) map[any]any {
	out := make(map[any]any)
	m.Range(func(key, value any) bool {
		out[key] = value
		return true
	})
	return out
}

// sweepStaleSyncMap deletes the keys of before that were not re-stored since
// before was taken. Rebuilds store fresh values first and sweep afterwards, so
// a concurrent reader never sees a key that exists in both the old and the new
// view go missing (the old clear-then-fill did, which turned live virtual keys
// into transient "not found" errors).
func sweepStaleSyncMap(m *sync.Map, before map[any]any) {
	for key, old := range before {
		if current, ok := m.Load(key); ok && sameStoredValue(current, old) {
			m.Delete(key)
		}
	}
}

// sameStoredValue reports whether a and b are the identical stored value.
// Values are pointers or slices of pointers; slices are not comparable with ==.
func sameStoredValue(a, b any) bool {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if !va.IsValid() || !vb.IsValid() || va.Type() != vb.Type() {
		return false
	}
	switch va.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return va.Pointer() == vb.Pointer()
	case reflect.Slice:
		return va.Pointer() == vb.Pointer() && va.Len() == vb.Len()
	}
	if va.Type().Comparable() {
		return a == b
	}
	return false
}

// rebuildInMemoryStructures rebuilds all in-memory data structures (lock-free)
func (gs *LocalGovernanceStore) rebuildInMemoryStructures(ctx context.Context, organizations []configstoreTables.TableOrganization, virtualKeys []configstoreTables.TableVirtualKey, budgets []configstoreTables.TableBudget, budgetUsages []configstoreTables.TableBudgetUsage, accounts []configstoreTables.TableAccount, wallets []configstoreTables.TableWallet, orgUnits []configstoreTables.TableOrgUnit, userOrgUnits []configstoreTables.TableUserOrgUnit, rateLimits []configstoreTables.TableRateLimit, modelConfigs []configstoreTables.TableModelConfig, providers []configstoreTables.TableProvider, configModels []configstoreTables.TableModel, routingRules []configstoreTables.TableRoutingRule, orgAllowedModelConfigs []configstoreTables.TableAllowedModelConfig, orgProviderAccessRows []configstoreTables.TableProviderAccess, orgUnitAllowedModelConfigs []configstoreTables.TableAllowedModelConfig, orgUnitProviderAccessRows []configstoreTables.TableProviderAccess, userAllowedModelConfigs []configstoreTables.TableAllowedModelConfig, userProviderAccessRows []configstoreTables.TableProviderAccess, carryRateLimitCounters bool) {
	// Store the new view first and sweep stale keys at the end (see sweepStaleSyncMap).
	beforeVirtualKeys := syncMapContents(&gs.virtualKeys)
	beforeOrganizations := syncMapContents(&gs.organizations)
	beforeBudgets := syncMapContents(&gs.budgets)
	beforeBudgetUsages := syncMapContents(&gs.budgetUsages)
	beforeAccounts := syncMapContents(&gs.accounts)
	beforeWallets := syncMapContents(&gs.wallets)
	beforeOrgUnits := syncMapContents(&gs.orgUnits)
	beforeUserOrgUnits := syncMapContents(&gs.userOrgUnits)
	beforeRateLimits := syncMapContents(&gs.rateLimits)
	beforeModelConfigs := syncMapContents(&gs.modelConfigs)
	beforeConfigModels := syncMapContents(&gs.configModels)
	beforeProviders := syncMapContents(&gs.providers)
	beforeRoutingRules := syncMapContents(&gs.routingRules)

	providerNameByID := make(map[string]string, len(providers))
	for i := range providers {
		providerNameByID[providers[i].ID] = providers[i].Name
	}
	for i := range configModels {
		cm := &configModels[i]
		providerName, ok := providerNameByID[cm.ProviderID]
		if !ok || providerName == "" {
			continue
		}
		cm.ProviderName = providerName
		key := fmt.Sprintf("%s:%s", providerName, cm.Name)
		gs.configModels.Store(key, cm)
	}

	for i := range organizations {
		org := &organizations[i]
		gs.organizations.Store(org.ID, org)
	}

	attachGovernanceFromReverseFK(budgets, rateLimits, providers, modelConfigs, virtualKeys)

	// Build budgets map
	for i := range budgets {
		budget := &budgets[i]
		gs.budgets.Store(budget.ID, budget)
	}

	// Build BudgetUsage map (service / provider / account / contract / user billing scopes)
	for i := range budgetUsages {
		usage := &budgetUsages[i]
		gs.budgetUsages.Store(usage.ID, usage)
	}

	// Build account map and its customer-organization index for hierarchy walks
	for i := range accounts {
		account := &accounts[i]
		gs.accounts.Store(account.ID, account)
	}

	for i := range wallets {
		wallet := &wallets[i]
		gs.wallets.Store(wallet.ID, wallet)
	}

	for i := range orgUnits {
		orgUnit := &orgUnits[i]
		gs.orgUnits.Store(orgUnit.ID, orgUnit)
	}
	for i := range userOrgUnits {
		mapping := &userOrgUnits[i]
		gs.userOrgUnits.Store(mapping.ID, mapping)
	}

	// Build rate limits map
	for i := range rateLimits {
		rateLimit := &rateLimits[i]
		if carryRateLimitCounters {
			gs.storeRateLimitKeepingCounters(rateLimit)
			continue
		}
		gs.rateLimits.Store(rateLimit.ID, rateLimit)
	}

	// Index org-level allowed model configs by scope_org_id for fast VK attachment.
	orgConfigsByOrgID := buildOrgConfigsByOrgID(orgAllowedModelConfigs)
	gs.orgConfigsMu.Lock()
	gs.orgConfigsByOrgID = orgConfigsByOrgID
	gs.orgConfigsMu.Unlock()

	// Index org-level provider access rows by scope_org_id for fast VK attachment.
	orgPAByOrgID := buildOrgProviderAccessByOrgID(orgProviderAccessRows)
	gs.orgProviderAccessMu.Lock()
	gs.orgProviderAccessByOrgID = orgPAByOrgID
	gs.orgProviderAccessMu.Unlock()

	gs.orgUnitConfigsMu.Lock()
	gs.orgUnitConfigsByOrgUnitID = buildOrgUnitConfigsByOrgUnitID(orgUnitAllowedModelConfigs)
	gs.orgUnitConfigsMu.Unlock()

	gs.orgUnitProviderAccessMu.Lock()
	gs.orgUnitProviderAccessByOrgUnitID = buildOrgUnitProviderAccessByOrgUnitID(orgUnitProviderAccessRows)
	gs.orgUnitProviderAccessMu.Unlock()

	gs.userConfigsMu.Lock()
	gs.userConfigsByUserID = buildUserConfigsByUserID(userAllowedModelConfigs)
	gs.userConfigsMu.Unlock()

	gs.userProviderAccessMu.Lock()
	gs.userProviderAccessByUserID = buildUserProviderAccessByUserID(userProviderAccessRows)
	gs.userProviderAccessMu.Unlock()

	// Build virtual keys map and track active VKs.
	// For each VK, collect org-level configs from its governance scope org and all ancestors.
	for i := range virtualKeys {
		vk := &virtualKeys[i]
		gs.attachOrgConfigsToVK(vk, orgConfigsByOrgID)
		gs.attachOrgProviderAccessToVK(vk, orgPAByOrgID)
		gs.storeVirtualKey(vk)
	}

	// Build model configs map
	// Key format: "modelName" for global configs, "modelName:provider" for provider-specific configs
	// Model names are normalized using GetBaseModelName to prevent duplicate config leakage
	// (e.g., "openai/gpt-4o" and "gpt-4o" both store under key "gpt-4o")
	for i := range modelConfigs {
		mc := &modelConfigs[i]
		if mc.Provider != nil {
			// Store under provider-specific key
			key := fmt.Sprintf("%s:%s", mc.ModelName, *mc.Provider)
			gs.modelConfigs.Store(key, mc)
		} else {
			// Global config (applies to all providers) - store under normalized model name
			key := mc.ModelName
			if gs.modelCatalog != nil {
				key = gs.modelCatalog.GetBaseModelName(mc.ModelName)
			}
			gs.modelConfigs.Store(key, mc)
		}
	}

	// Build providers map
	// Key format: provider name (e.g., "openai", "anthropic")
	for i := range providers {
		provider := &providers[i]
		gs.providers.Store(provider.Name, provider)
	}

	// Build routing rules map - O(n) single pass
	// Key format: "scope:scopeID" (scopeID empty string for global)
	rulesMap := make(map[string][]*configstoreTables.TableRoutingRule)

	for i := range routingRules {
		rule := &routingRules[i]
		key := rule.RoutingRulesCacheKey()

		// Group rules by key
		rulesMap[key] = append(rulesMap[key], rule)
	}

	// Sort each group by priority ASC (0 is highest priority, higher numbers are lower priority)
	for key, rules := range rulesMap {
		sort.Slice(rules, func(i, j int) bool {
			return rules[i].Priority < rules[j].Priority
		})
		gs.routingRules.Store(key, rules)
	}

	sweepStaleSyncMap(&gs.virtualKeys, beforeVirtualKeys)
	sweepStaleSyncMap(&gs.organizations, beforeOrganizations)
	sweepStaleSyncMap(&gs.budgets, beforeBudgets)
	sweepStaleSyncMap(&gs.budgetUsages, beforeBudgetUsages)
	sweepStaleSyncMap(&gs.accounts, beforeAccounts)
	sweepStaleSyncMap(&gs.wallets, beforeWallets)
	// Indexes range the live maps. Rebuild them after the sweep so a dropped
	// account or wallet is not left reachable through the secondary index.
	gs.reindexAccountsByCustomerOrg()
	gs.reindexWalletsByAccount()
	sweepStaleSyncMap(&gs.orgUnits, beforeOrgUnits)
	sweepStaleSyncMap(&gs.userOrgUnits, beforeUserOrgUnits)
	sweepStaleSyncMap(&gs.rateLimits, beforeRateLimits)
	sweepStaleSyncMap(&gs.modelConfigs, beforeModelConfigs)
	sweepStaleSyncMap(&gs.configModels, beforeConfigModels)
	sweepStaleSyncMap(&gs.providers, beforeProviders)
	sweepStaleSyncMap(&gs.routingRules, beforeRoutingRules)

	// Pre-compile all routing rule programs to avoid first-request latency
	gs.routingRules.Range(func(key, value interface{}) bool {
		if rules, ok := value.([]*configstoreTables.TableRoutingRule); ok {
			for _, rule := range rules {
				if _, err := gs.GetRoutingProgram(ctx, rule); err != nil {
					gs.logger.Warn("Failed to pre-compile routing program for rule %s: %v", rule.Name, err)
				}
			}
		}
		return true
	})

	// Load last DB usages from database entities (assign and populate inside mutexes to avoid race with ResetExpired*InMemory)
	gs.LastDBUsagesBudgetsMu.Lock()
	gs.LastDBUsagesBudgets = make(map[string]float64)
	for i := range budgets {
		budget := &budgets[i]
		gs.LastDBUsagesBudgets[budget.ID] = budget.CurrentUsage
	}
	gs.LastDBUsagesBudgetsMu.Unlock()

	gs.LastDBUsagesRateLimitsRequestsMu.Lock()
	gs.LastDBUsagesRateLimitsTokensMu.Lock()
	gs.LastDBUsagesRequestsRateLimits = make(map[string]int64)
	gs.LastDBUsagesTokensRateLimits = make(map[string]int64)
	for i := range rateLimits {
		rateLimit := &rateLimits[i]
		gs.LastDBUsagesRequestsRateLimits[rateLimit.ID] = rateLimit.RequestCurrentUsage
		gs.LastDBUsagesTokensRateLimits[rateLimit.ID] = rateLimit.TokenCurrentUsage
	}
	gs.LastDBUsagesRateLimitsTokensMu.Unlock()
	gs.LastDBUsagesRateLimitsRequestsMu.Unlock()
}

// collectRateLimitsFromHierarchy collects rate limits and their metadata from the hierarchy (Provider Configs → VK → Team → Customer)
func (gs *LocalGovernanceStore) collectRateLimitsFromHierarchy(ctx context.Context, vk *configstoreTables.TableVirtualKey, requestedProvider schemas.ModelProvider) map[string][]*configstoreTables.TableRateLimit {
	if vk == nil {
		return nil
	}

	rateLimitsWithCategories := map[string][]*configstoreTables.TableRateLimit{}
	seen := map[string]bool{}

	for _, pc := range vk.AllowedModelConfigs {
		if pc.Provider == string(requestedProvider) {
			appendLiveRateLimitsFromSlice(gs, rateLimitsWithCategories, pc.Provider, pc.RateLimits, seen)
		}
	}

	appendLiveRateLimitsFromSlice(gs, rateLimitsWithCategories, "VK", vk.RateLimits, seen)

	if scopeOrgID := vk.GovernanceScopeOrgID(); scopeOrgID != nil {
		gs.appendOrgHierarchyRateLimits(*scopeOrgID, rateLimitsWithCategories, seen)
	}
	return rateLimitsWithCategories
}

// collectBudgetsFromHierarchy collects budgets and their metadata from the hierarchy (Provider Configs → VK → Customer -> User -> Team → BusinessUnit)
func (gs *LocalGovernanceStore) collectBudgetsFromHierarchy(_ context.Context, vk *configstoreTables.TableVirtualKey, requestedProvider schemas.ModelProvider) EntityWiseBudgets {
	if vk == nil {
		return nil
	}
	entityWiseBudgets := make(EntityWiseBudgets)
	// Collect all budgets in hierarchy order using lock-free sync.Map access (Provider Configs → VK → Team → Customer)
	seen := make(map[string]bool)
	for _, pc := range vk.AllowedModelConfigs {
		if pc.Provider != string(requestedProvider) {
			continue
		}
		// Multi-budgets
		for _, b := range pc.Budgets {
			if seen[b.ID] {
				continue
			}
			if budgetValue, exists := gs.budgets.Load(b.ID); exists && budgetValue != nil {
				if budget, ok := budgetValue.(*configstoreTables.TableBudget); ok && budget != nil {
					if categoryBudgets := entityWiseBudgets[pc.Provider]; categoryBudgets == nil {
						entityWiseBudgets[pc.Provider] = []*configstoreTables.TableBudget{}
					}
					entityWiseBudgets[pc.Provider] = append(entityWiseBudgets[pc.Provider], budget)
					seen[budget.ID] = true
				}
			}
		}
	}
	// VK-level multi-budgets
	for _, b := range vk.Budgets {
		if seen[b.ID] {
			continue
		}
		if budgetValue, exists := gs.budgets.Load(b.ID); exists && budgetValue != nil {
			if budget, ok := budgetValue.(*configstoreTables.TableBudget); ok && budget != nil {
				if categoryBudgets := entityWiseBudgets["VK"]; categoryBudgets == nil {
					entityWiseBudgets["VK"] = []*configstoreTables.TableBudget{}
				}
				entityWiseBudgets["VK"] = append(entityWiseBudgets["VK"], budget)
				seen[budget.ID] = true
			}
		}
	}
	if scopeOrgID := vk.GovernanceScopeOrgID(); scopeOrgID != nil {
		gs.appendOrgHierarchyBudgets(*scopeOrgID, entityWiseBudgets, seen)
	}
	return entityWiseBudgets
}

// collectBudgetIDsFromMemory collects budget IDs from in-memory store data (lock-free)
func (gs *LocalGovernanceStore) collectBudgetIDsFromMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider) []string {
	budgetsWithCategory := gs.collectBudgetsFromHierarchy(ctx, vk, provider)
	budgetIDs := []string{}
	for _, budgets := range budgetsWithCategory {
		for _, budget := range budgets {
			budgetIDs = append(budgetIDs, budget.ID)
		}
	}
	return budgetIDs
}

// collectRateLimitIDsFromMemory collects rate limit IDs from in-memory store data (lock-free)
func (gs *LocalGovernanceStore) collectRateLimitIDsFromMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, provider schemas.ModelProvider) []string {
	rateLimitsWithCategories := gs.collectRateLimitsFromHierarchy(ctx, vk, provider)
	rateLimitIDs := []string{}
	for _, rateLimits := range rateLimitsWithCategories {
		for _, rateLimit := range rateLimits {
			rateLimitIDs = append(rateLimitIDs, rateLimit.ID)
		}
	}
	return rateLimitIDs
}

// CollectApplicableGovernanceIDs returns the budget and rate-limit IDs that are
// affected by a request with the given virtual key, provider, and model.
// It combines provider-level, model-level, and VK-hierarchy (team/customer) IDs.
// All lookups are fast in-memory sync.Map reads.
func (gs *LocalGovernanceStore) CollectApplicableGovernanceIDs(ctx context.Context, virtualKey string, provider schemas.ModelProvider, model string) (budgetIDs []string, rateLimitIDs []string) {
	seenBudgets := map[string]bool{}
	seenRateLimits := map[string]bool{}

	// --- Provider-level ---
	if provider != "" {
		providerKey := string(provider)
		if value, exists := gs.providers.Load(providerKey); exists && value != nil {
			if pt, ok := value.(*configstoreTables.TableProvider); ok && pt != nil {
				budgetIDs = appendBudgetIDs(budgetIDs, seenBudgets, pt.Budgets)
				rateLimitIDs = appendRateLimitIDs(rateLimitIDs, seenRateLimits, pt.RateLimits)
			}
		}
	}

	// --- Model-level ---
	if model != "" {
		// model+provider specific config
		if provider != "" {
			key := fmt.Sprintf("%s:%s", model, string(provider))
			if value, exists := gs.modelConfigs.Load(key); exists && value != nil {
				if mc, ok := value.(*configstoreTables.TableModelConfig); ok && mc != nil {
					budgetIDs = appendBudgetIDs(budgetIDs, seenBudgets, mc.Budgets)
					rateLimitIDs = appendRateLimitIDs(rateLimitIDs, seenRateLimits, mc.RateLimits)
				}
			}
		}
		// model-only config
		if mc, _ := gs.findModelOnlyConfig(ctx, model); mc != nil {
			budgetIDs = appendBudgetIDs(budgetIDs, seenBudgets, mc.Budgets)
			rateLimitIDs = appendRateLimitIDs(rateLimitIDs, seenRateLimits, mc.RateLimits)
		}
	}

	// --- VK hierarchy (provider-config → VK → team → customer) ---
	if virtualKey != "" {
		if vk, exists := gs.GetVirtualKey(ctx, virtualKey); exists && vk != nil {
			for _, id := range gs.collectBudgetIDsFromMemory(ctx, vk, provider) {
				if !seenBudgets[id] {
					budgetIDs = append(budgetIDs, id)
					seenBudgets[id] = true
				}
			}
			for _, id := range gs.collectRateLimitIDsFromMemory(ctx, vk, provider) {
				if !seenRateLimits[id] {
					rateLimitIDs = append(rateLimitIDs, id)
					seenRateLimits[id] = true
				}
			}
		}
	}

	return budgetIDs, rateLimitIDs
}

// PUBLIC API METHODS

// CreateVirtualKeyInMemory adds a new virtual key to the in-memory store (lock-free)
func (gs *LocalGovernanceStore) CreateVirtualKeyInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey) {
	if vk == nil {
		return // Nothing to create
	}

	// Store budgets
	for i := range vk.Budgets {
		vk.Budgets[i].IsCalendarAligned = vk.CalendarAligned
		gs.budgets.Store(vk.Budgets[i].ID, &vk.Budgets[i])
	}

	// Create associated rate limits
	for i := range vk.RateLimits {
		vk.RateLimits[i].IsCalendarAligned = vk.CalendarAligned
		gs.rateLimits.Store(vk.RateLimits[i].ID, &vk.RateLimits[i])
	}

	// Create provider config budgets and rate limits if they exist
	if vk.AllowedModelConfigs != nil {
		for i := range vk.AllowedModelConfigs {
			pc := &vk.AllowedModelConfigs[i]
			for j := range pc.Budgets {
				pc.Budgets[j].IsCalendarAligned = vk.CalendarAligned
				gs.budgets.Store(pc.Budgets[j].ID, &pc.Budgets[j])
			}
			for j := range pc.RateLimits {
				pc.RateLimits[j].IsCalendarAligned = vk.CalendarAligned
				gs.rateLimits.Store(pc.RateLimits[j].ID, &pc.RateLimits[j])
			}
		}
	}

	gs.attachOrgConfigsToVK(vk)
	gs.attachOrgProviderAccessToVK(vk)
	gs.storeVirtualKey(vk)
}

// buildOrgConfigsByOrgID indexes aggregated org-scoped provider configs by scope_org_id.
func buildOrgConfigsByOrgID(configs []configstoreTables.TableAllowedModelConfig) map[string][]configstoreTables.TableAllowedModelConfig {
	orgConfigsByOrgID := make(map[string][]configstoreTables.TableAllowedModelConfig)
	for i := range configs {
		c := &configs[i]
		if c.ScopeOrgID == nil || *c.ScopeOrgID == "" {
			continue
		}
		orgConfigsByOrgID[*c.ScopeOrgID] = append(orgConfigsByOrgID[*c.ScopeOrgID], *c)
	}
	return orgConfigsByOrgID
}

// attachOrgConfigsToVK attaches org-level allowed model configs from the indexed map
// based on the VK's governance scope org and its ancestors.
func (gs *LocalGovernanceStore) attachOrgConfigsToVK(vk *configstoreTables.TableVirtualKey, orgConfigsByOrgID ...map[string][]configstoreTables.TableAllowedModelConfig) {
	if vk == nil {
		return
	}
	var index map[string][]configstoreTables.TableAllowedModelConfig
	if len(orgConfigsByOrgID) > 0 && orgConfigsByOrgID[0] != nil {
		index = orgConfigsByOrgID[0]
	} else {
		gs.orgConfigsMu.RLock()
		index = gs.orgConfigsByOrgID
		gs.orgConfigsMu.RUnlock()
	}
	vk.OrgAllowedModelConfigs = nil
	if len(index) == 0 {
		return
	}
	scopeOrgID := vk.GovernanceScopeOrgIDString()
	if scopeOrgID == "" {
		return
	}
	ancestorIDs := gs.CollectOrgAncestorIDs(scopeOrgID)
	allOrgIDs := append([]string{scopeOrgID}, ancestorIDs...)
	seen := make(map[string]bool)
	for _, orgID := range allOrgIDs {
		for _, cfg := range index[orgID] {
			key := cfg.Provider + ":" + orgID
			if !seen[key] {
				seen[key] = true
				vk.OrgAllowedModelConfigs = append(vk.OrgAllowedModelConfigs, cfg)
			}
		}
	}
}

func (gs *LocalGovernanceStore) reloadOrgAllowedModelConfigs(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	configs, err := gs.configStore.GetOrgAllowedModelConfigs(ctx, nil)
	if err != nil {
		return err
	}
	orgConfigsByOrgID := buildOrgConfigsByOrgID(configs)
	gs.orgConfigsMu.Lock()
	gs.orgConfigsByOrgID = orgConfigsByOrgID
	gs.orgConfigsMu.Unlock()

	gs.virtualKeys.Range(func(_, value interface{}) bool {
		vk, ok := value.(*configstoreTables.TableVirtualKey)
		if !ok || vk == nil {
			return true
		}
		clone := *vk
		gs.attachOrgConfigsToVK(&clone, orgConfigsByOrgID)
		gs.virtualKeys.Store(vk.ID, &clone)
		return true
	})
	return nil
}

// buildOrgProviderAccessByOrgID indexes org-scoped provider access rows by scope_org_id.
func buildOrgProviderAccessByOrgID(rows []configstoreTables.TableProviderAccess) map[string][]configstoreTables.TableProviderAccess {
	index := make(map[string][]configstoreTables.TableProviderAccess)
	for i := range rows {
		r := &rows[i]
		if r.ScopeOrgID == nil || *r.ScopeOrgID == "" {
			continue
		}
		index[*r.ScopeOrgID] = append(index[*r.ScopeOrgID], *r)
	}
	return index
}

// attachOrgProviderAccessToVK aggregates org-level provider access policies from the VK's
// governance scope org and all its ancestors, merges them using most-restrictive-wins
// semantics, and stores the result on vk.OrgProviderAccessPolicy.
func (gs *LocalGovernanceStore) attachOrgProviderAccessToVK(vk *configstoreTables.TableVirtualKey, indexOverride ...map[string][]configstoreTables.TableProviderAccess) {
	if vk == nil {
		return
	}
	var index map[string][]configstoreTables.TableProviderAccess
	if len(indexOverride) > 0 && indexOverride[0] != nil {
		index = indexOverride[0]
	} else {
		gs.orgProviderAccessMu.RLock()
		index = gs.orgProviderAccessByOrgID
		gs.orgProviderAccessMu.RUnlock()
	}
	vk.OrgProviderAccessPolicy = nil
	if len(index) == 0 {
		return
	}
	scopeOrgID := vk.GovernanceScopeOrgIDString()
	if scopeOrgID == "" {
		return
	}
	ancestorIDs := gs.CollectOrgAncestorIDs(scopeOrgID)
	allOrgIDs := append([]string{scopeOrgID}, ancestorIDs...)

	var perOrgPolicies []*configstore.ProviderAccessPolicy
	for _, orgID := range allOrgIDs {
		orgRows := index[orgID]
		if len(orgRows) == 0 {
			continue
		}
		policy := configstore.AggregateProviderAccess(orgRows)
		if policy != nil {
			perOrgPolicies = append(perOrgPolicies, policy)
		}
	}
	if len(perOrgPolicies) == 0 {
		return
	}
	vk.OrgProviderAccessPolicy = configstore.MergeProviderAccessPolicies(perOrgPolicies...)
}

func (gs *LocalGovernanceStore) reloadOrgProviderAccess(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	rows, err := gs.configStore.GetOrgProviderAccess(ctx, nil)
	if err != nil {
		return err
	}
	index := buildOrgProviderAccessByOrgID(rows)
	gs.orgProviderAccessMu.Lock()
	gs.orgProviderAccessByOrgID = index
	gs.orgProviderAccessMu.Unlock()

	gs.virtualKeys.Range(func(_, value interface{}) bool {
		vk, ok := value.(*configstoreTables.TableVirtualKey)
		if !ok || vk == nil {
			return true
		}
		clone := *vk
		gs.attachOrgProviderAccessToVK(&clone, index)
		gs.virtualKeys.Store(vk.ID, &clone)
		return true
	})
	return nil
}

func buildOrgUnitConfigsByOrgUnitID(configs []configstoreTables.TableAllowedModelConfig) map[string][]configstoreTables.TableAllowedModelConfig {
	index := make(map[string][]configstoreTables.TableAllowedModelConfig)
	for i := range configs {
		config := &configs[i]
		if config.ScopeOrgUnitID == nil || strings.TrimSpace(*config.ScopeOrgUnitID) == "" {
			continue
		}
		index[*config.ScopeOrgUnitID] = append(index[*config.ScopeOrgUnitID], *config)
	}
	return index
}

func buildOrgUnitProviderAccessByOrgUnitID(rows []configstoreTables.TableProviderAccess) map[string][]configstoreTables.TableProviderAccess {
	index := make(map[string][]configstoreTables.TableProviderAccess)
	for i := range rows {
		row := &rows[i]
		if row.ScopeOrgUnitID == nil || strings.TrimSpace(*row.ScopeOrgUnitID) == "" {
			continue
		}
		index[*row.ScopeOrgUnitID] = append(index[*row.ScopeOrgUnitID], *row)
	}
	return index
}

func (gs *LocalGovernanceStore) reloadOrgUnitAllowedModelConfigs(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	configs, err := gs.configStore.GetOrgUnitAllowedModelConfigs(ctx, nil)
	if err != nil {
		return err
	}
	index := buildOrgUnitConfigsByOrgUnitID(configs)
	gs.orgUnitConfigsMu.Lock()
	gs.orgUnitConfigsByOrgUnitID = index
	gs.orgUnitConfigsMu.Unlock()
	return nil
}

func (gs *LocalGovernanceStore) reloadOrgUnitProviderAccess(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	rows, err := gs.configStore.GetOrgUnitProviderAccess(ctx, nil)
	if err != nil {
		return err
	}
	index := buildOrgUnitProviderAccessByOrgUnitID(rows)
	gs.orgUnitProviderAccessMu.Lock()
	gs.orgUnitProviderAccessByOrgUnitID = index
	gs.orgUnitProviderAccessMu.Unlock()
	return nil
}

func buildUserConfigsByUserID(configs []configstoreTables.TableAllowedModelConfig) map[string][]configstoreTables.TableAllowedModelConfig {
	index := make(map[string][]configstoreTables.TableAllowedModelConfig)
	for i := range configs {
		config := &configs[i]
		if config.ScopeUserID == nil || strings.TrimSpace(*config.ScopeUserID) == "" {
			continue
		}
		index[*config.ScopeUserID] = append(index[*config.ScopeUserID], *config)
	}
	return index
}

func buildUserProviderAccessByUserID(rows []configstoreTables.TableProviderAccess) map[string][]configstoreTables.TableProviderAccess {
	index := make(map[string][]configstoreTables.TableProviderAccess)
	for i := range rows {
		row := &rows[i]
		if row.ScopeUserID == nil || strings.TrimSpace(*row.ScopeUserID) == "" {
			continue
		}
		index[*row.ScopeUserID] = append(index[*row.ScopeUserID], *row)
	}
	return index
}

func (gs *LocalGovernanceStore) reloadUserAllowedModelConfigs(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	configs, err := gs.configStore.GetUserAllowedModelConfigs(ctx, nil)
	if err != nil {
		return err
	}
	index := buildUserConfigsByUserID(configs)
	gs.userConfigsMu.Lock()
	gs.userConfigsByUserID = index
	gs.userConfigsMu.Unlock()
	return nil
}

func (gs *LocalGovernanceStore) reloadUserProviderAccess(ctx context.Context) error {
	if gs.configStore == nil {
		return fmt.Errorf("config store is not configured")
	}
	rows, err := gs.configStore.GetUserProviderAccess(ctx, nil)
	if err != nil {
		return err
	}
	index := buildUserProviderAccessByUserID(rows)
	gs.userProviderAccessMu.Lock()
	gs.userProviderAccessByUserID = index
	gs.userProviderAccessMu.Unlock()
	return nil
}

// UpdateVirtualKeyInMemory updates an existing virtual key in the in-memory store (lock-free)
func (gs *LocalGovernanceStore) UpdateVirtualKeyInMemory(ctx context.Context, vk *configstoreTables.TableVirtualKey, budgetBaselines map[string]float64, rateLimitTokensBaselines map[string]int64, rateLimitRequestsBaselines map[string]int64) {
	if vk == nil {
		return // Nothing to update
	}

	// Do not update the current usage of the rate limit, as it will be updated by the usage tracker.
	// But update if max limit or reset duration changes.
	existingVKValue, exists := gs.virtualKeys.Load(vk.ID)
	if exists && existingVKValue != nil {
		existingVK, ok := existingVKValue.(*configstoreTables.TableVirtualKey)
		if !ok || existingVK == nil {
			return // Nothing to update
		}

		// Create clone to avoid modifying the original
		clone := *vk

		// Collect all incoming budget IDs across VK + provider configs to avoid
		// deleting a budget that was moved between VK-level and PC-level in one update.
		allNewBudgetIDs := make(map[string]bool)
		for i := range clone.Budgets {
			allNewBudgetIDs[clone.Budgets[i].ID] = true
		}
		for i := range clone.AllowedModelConfigs {
			for j := range clone.AllowedModelConfigs[i].Budgets {
				allNewBudgetIDs[clone.AllowedModelConfigs[i].Budgets[j].ID] = true
			}
		}

		// Update multi-budgets for VK
		for i := range clone.Budgets {
			// Preserve existing usage from memory
			if existingBudgetValue, exists := gs.budgets.Load(clone.Budgets[i].ID); exists && existingBudgetValue != nil {
				if existingBudget, ok := existingBudgetValue.(*configstoreTables.TableBudget); ok && existingBudget != nil {
					clone.Budgets[i].CurrentUsage = existingBudget.CurrentUsage
					clone.Budgets[i].LastReset = existingBudget.LastReset
				}
			}
			clone.Budgets[i].IsCalendarAligned = clone.CalendarAligned
			gs.budgets.Store(clone.Budgets[i].ID, &clone.Budgets[i])
		}
		// Delete removed multi-budgets
		for _, oldBudget := range existingVK.Budgets {
			if !allNewBudgetIDs[oldBudget.ID] {
				gs.DeleteBudget(ctx, oldBudget.ID)
			}
		}

		allNewRateLimitIDs := make(map[string]bool)
		for i := range clone.RateLimits {
			allNewRateLimitIDs[clone.RateLimits[i].ID] = true
		}
		for i := range clone.AllowedModelConfigs {
			for j := range clone.AllowedModelConfigs[i].RateLimits {
				allNewRateLimitIDs[clone.AllowedModelConfigs[i].RateLimits[j].ID] = true
			}
		}

		for i := range clone.RateLimits {
			if existingRateLimitValue, exists := gs.rateLimits.Load(clone.RateLimits[i].ID); exists && existingRateLimitValue != nil {
				if existingRateLimit, ok := existingRateLimitValue.(*configstoreTables.TableRateLimit); ok && existingRateLimit != nil {
					clone.RateLimits[i].TokenCurrentUsage = existingRateLimit.TokenCurrentUsage
					clone.RateLimits[i].RequestCurrentUsage = existingRateLimit.RequestCurrentUsage
					clone.RateLimits[i].TokenLastReset = existingRateLimit.TokenLastReset
					clone.RateLimits[i].RequestLastReset = existingRateLimit.RequestLastReset
				}
			}
			clone.RateLimits[i].IsCalendarAligned = clone.CalendarAligned
			gs.rateLimits.Store(clone.RateLimits[i].ID, &clone.RateLimits[i])
		}
		for _, oldRL := range existingVK.RateLimits {
			if !allNewRateLimitIDs[oldRL.ID] {
				gs.DeleteRateLimit(ctx, oldRL.ID)
			}
		}

		if clone.AllowedModelConfigs != nil {
			// Create a map of existing provider configs by ID for fast lookup
			existingAllowedModelConfigs := make(map[string]configstoreTables.TableAllowedModelConfig)
			if existingVK.AllowedModelConfigs != nil {
				for _, existingPC := range existingVK.AllowedModelConfigs {
					existingAllowedModelConfigs[existingPC.ID] = existingPC
				}
			}

			// Process each new/updated provider config
			for i := range clone.AllowedModelConfigs {
				for j := range clone.AllowedModelConfigs[i].RateLimits {
					rl := &clone.AllowedModelConfigs[i].RateLimits[j]
					if existingRateLimitValue, exists := gs.rateLimits.Load(rl.ID); exists && existingRateLimitValue != nil {
						if existingRateLimit, ok := existingRateLimitValue.(*configstoreTables.TableRateLimit); ok && existingRateLimit != nil {
							rl.TokenCurrentUsage = existingRateLimit.TokenCurrentUsage
							rl.RequestCurrentUsage = existingRateLimit.RequestCurrentUsage
							rl.TokenLastReset = existingRateLimit.TokenLastReset
							rl.RequestLastReset = existingRateLimit.RequestLastReset
						}
					}
					rl.IsCalendarAligned = clone.CalendarAligned
					gs.rateLimits.Store(rl.ID, rl)
				}
				if existingPC, exists := existingAllowedModelConfigs[clone.AllowedModelConfigs[i].ID]; exists {
					for _, oldRL := range existingPC.RateLimits {
						if !allNewRateLimitIDs[oldRL.ID] {
							gs.DeleteRateLimit(ctx, oldRL.ID)
						}
					}
				}
				// Update multi-budgets for provider config
				for j := range clone.AllowedModelConfigs[i].Budgets {
					b := &clone.AllowedModelConfigs[i].Budgets[j]
					if existingBudgetValue, exists := gs.budgets.Load(b.ID); exists && existingBudgetValue != nil {
						if existingBudget, ok := existingBudgetValue.(*configstoreTables.TableBudget); ok && existingBudget != nil {
							b.CurrentUsage = existingBudget.CurrentUsage
							b.LastReset = existingBudget.LastReset
						}
					}
					b.IsCalendarAligned = clone.CalendarAligned
					gs.budgets.Store(b.ID, b)
				}
				// Delete removed multi-budgets for this provider config
				if existingPC, exists := existingAllowedModelConfigs[clone.AllowedModelConfigs[i].ID]; exists {
					for _, oldBudget := range existingPC.Budgets {
						if !allNewBudgetIDs[oldBudget.ID] {
							gs.DeleteBudget(ctx, oldBudget.ID)
						}
					}
				}
			}
			// Clean up orphaned rate limits and budgets from old provider configs
			// whose IDs changed (e.g., AP propagation replaces all configs with
			// new DB row IDs). Without this, stale entries leak memory and
			// pollute gossip baselines.
			for _, oldPC := range existingVK.AllowedModelConfigs {
				for _, oldRL := range oldPC.RateLimits {
					if !allNewRateLimitIDs[oldRL.ID] {
						gs.DeleteRateLimit(ctx, oldRL.ID)
					}
				}
				for _, oldBudget := range oldPC.Budgets {
					if !allNewBudgetIDs[oldBudget.ID] {
						gs.DeleteBudget(ctx, oldBudget.ID)
					}
				}
			}
		}
		gs.attachOrgConfigsToVK(&clone)
		gs.attachOrgProviderAccessToVK(&clone)
		gs.storeVirtualKey(&clone)
	} else {
		gs.attachOrgConfigsToVK(vk)
		gs.attachOrgProviderAccessToVK(vk)
		gs.CreateVirtualKeyInMemory(ctx, vk)
	}
}

// DeleteVirtualKeyInMemory removes a virtual key from the in-memory store
func (gs *LocalGovernanceStore) DeleteVirtualKeyInMemory(ctx context.Context, vkID string) {
	if vkID == "" {
		return // Nothing to delete
	}

	value, exists := gs.virtualKeys.Load(vkID)
	if !exists || value == nil {
		return
	}
	vk, ok := value.(*configstoreTables.TableVirtualKey)
	if !ok || vk == nil {
		gs.virtualKeys.Delete(vkID)
		return
	}

	for _, b := range vk.Budgets {
		gs.DeleteBudget(ctx, b.ID)
	}
	for _, rl := range vk.RateLimits {
		gs.DeleteRateLimit(ctx, rl.ID)
	}
	if vk.AllowedModelConfigs != nil {
		for _, pc := range vk.AllowedModelConfigs {
			for _, b := range pc.Budgets {
				gs.DeleteBudget(ctx, b.ID)
			}
			for _, rl := range pc.RateLimits {
				gs.DeleteRateLimit(ctx, rl.ID)
			}
		}
	}
	gs.virtualKeys.Delete(vkID)
}

// CollectOrgAncestorIDs returns orgID and each ancestor up to the root (child-first order).
func (gs *LocalGovernanceStore) CollectOrgAncestorIDs(orgID string) []string {
	if orgID == "" {
		return nil
	}
	ids := make([]string, 0, 4)
	gs.walkOrgAncestors(orgID, func(id string) bool {
		ids = append(ids, id)
		return true
	})
	return ids
}

// GetUserGovernance retrieves user governance data by user ID (enterprise-only, lock-free)
func (gs *LocalGovernanceStore) GetUserGovernance(ctx context.Context, userID string) (*UserGovernance, bool) {
	// User governance is part of enterprise
	return nil, false
}

// CreateUserGovernanceInMemory adds user governance data to the in-memory store (enterprise-only)
func (gs *LocalGovernanceStore) CreateUserGovernanceInMemory(ctx context.Context, userID string, budget *configstoreTables.TableBudget, rateLimit *configstoreTables.TableRateLimit) {
	// NoOp
	// Available in enterprise
}

// UpdateUserGovernanceInMemory updates user governance data in the in-memory store (enterprise-only)
func (gs *LocalGovernanceStore) UpdateUserGovernanceInMemory(ctx context.Context, userID string, budget *configstoreTables.TableBudget, rateLimit *configstoreTables.TableRateLimit) {
	// NoOp
	// Available in enterprise
}

// DeleteUserGovernanceInMemory removes user governance data from the in-memory store (enterprise-only)
func (gs *LocalGovernanceStore) DeleteUserGovernanceInMemory(ctx context.Context, userID string) {
	// NoOp
	// Available in enterprise
}

// UpdateModelConfigInMemory adds or updates a model config in the in-memory store (lock-free)
// Preserves existing usage values when updating budgets and rate limits
// Returns the updated model config with potentially modified usage values
func (gs *LocalGovernanceStore) UpdateModelConfigInMemory(ctx context.Context, mc *configstoreTables.TableModelConfig) *configstoreTables.TableModelConfig {
	if mc == nil {
		return nil // Nothing to update
	}

	// Clone to avoid modifying the original
	clone := *mc

	for i := range clone.Budgets {
		if existingBudgetValue, exists := gs.budgets.Load(clone.Budgets[i].ID); exists && existingBudgetValue != nil {
			if eb, ok := existingBudgetValue.(*configstoreTables.TableBudget); ok && eb != nil {
				clone.Budgets[i].CurrentUsage = eb.CurrentUsage
			}
		}
		gs.budgets.Store(clone.Budgets[i].ID, &clone.Budgets[i])
	}

	for i := range clone.RateLimits {
		if existingRateLimitValue, exists := gs.rateLimits.Load(clone.RateLimits[i].ID); exists && existingRateLimitValue != nil {
			if erl, ok := existingRateLimitValue.(*configstoreTables.TableRateLimit); ok && erl != nil {
				clone.RateLimits[i].TokenCurrentUsage = erl.TokenCurrentUsage
				clone.RateLimits[i].RequestCurrentUsage = erl.RequestCurrentUsage
			}
		}
		gs.rateLimits.Store(clone.RateLimits[i].ID, &clone.RateLimits[i])
	}
	// Key format: "modelName" for global configs, "modelName:provider" for provider-specific configs
	if clone.Provider != nil {
		key := fmt.Sprintf("%s:%s", clone.ModelName, *clone.Provider)
		gs.modelConfigs.Store(key, &clone)
	} else {
		key := clone.ModelName
		if gs.modelCatalog != nil {
			key = gs.modelCatalog.GetBaseModelName(clone.ModelName)
		}
		gs.modelConfigs.Store(key, &clone)
	}

	return &clone
}

// DeleteModelConfigInMemory removes a model config from the in-memory store (lock-free)
func (gs *LocalGovernanceStore) DeleteModelConfigInMemory(ctx context.Context, mcID string) {
	if mcID == "" {
		return // Nothing to delete
	}

	// Find and delete the model config by ID
	gs.modelConfigs.Range(func(key, value interface{}) bool {
		mc, ok := value.(*configstoreTables.TableModelConfig)
		if !ok || mc == nil {
			return true // continue iteration
		}

		if mc.ID == mcID {
			for _, b := range mc.Budgets {
				gs.DeleteBudget(ctx, b.ID)
			}
			for _, rl := range mc.RateLimits {
				gs.DeleteRateLimit(ctx, rl.ID)
			}

			gs.modelConfigs.Delete(key)
			return false // stop iteration
		}
		return true // continue iteration
	})
}

// UpdateProviderInMemory adds or updates a provider in the in-memory store (lock-free)
// Preserves existing usage values when updating budgets and rate limits
// Returns the updated provider with potentially modified usage values
func (gs *LocalGovernanceStore) UpdateProviderInMemory(ctx context.Context, provider *configstoreTables.TableProvider) *configstoreTables.TableProvider {
	if provider == nil {
		return nil // Nothing to update
	}

	// Clone to avoid modifying the original
	clone := *provider

	for i := range clone.Budgets {
		if existingBudgetValue, exists := gs.budgets.Load(clone.Budgets[i].ID); exists && existingBudgetValue != nil {
			if eb, ok := existingBudgetValue.(*configstoreTables.TableBudget); ok && eb != nil {
				clone.Budgets[i].CurrentUsage = eb.CurrentUsage
			}
		}
		gs.budgets.Store(clone.Budgets[i].ID, &clone.Budgets[i])
	}

	for i := range clone.RateLimits {
		if existingRateLimitValue, exists := gs.rateLimits.Load(clone.RateLimits[i].ID); exists && existingRateLimitValue != nil {
			if erl, ok := existingRateLimitValue.(*configstoreTables.TableRateLimit); ok && erl != nil {
				clone.RateLimits[i].TokenCurrentUsage = erl.TokenCurrentUsage
				clone.RateLimits[i].RequestCurrentUsage = erl.RequestCurrentUsage
			}
		}
		gs.rateLimits.Store(clone.RateLimits[i].ID, &clone.RateLimits[i])
	}

	// Provider name is the runtime lookup key for config_models.service_id
	// (providerName:modelName). Renames must re-key that map and drop the old
	// providers entry — config_models rows themselves are not updated_at-bumped
	// on provider rename, so they won't arrive in the same refresh delta.
	newName := strings.TrimSpace(clone.Name)
	if oldName := gs.findProviderNameByID(clone.ID); oldName != "" && newName != "" && oldName != newName {
		gs.rekeyConfigModelsForProviderRename(oldName, newName)
		gs.providers.Delete(oldName)
	}

	gs.providers.Store(clone.Name, &clone)

	return &clone
}

// findProviderNameByID returns the in-memory provider name for the given config_providers.id.
func (gs *LocalGovernanceStore) findProviderNameByID(providerID string) string {
	if strings.TrimSpace(providerID) == "" {
		return ""
	}
	var found string
	gs.providers.Range(func(key, value interface{}) bool {
		provider, ok := value.(*configstoreTables.TableProvider)
		if !ok || provider == nil || provider.ID != providerID {
			return true
		}
		found = strings.TrimSpace(provider.Name)
		if found == "" {
			if name, ok := key.(string); ok {
				found = strings.TrimSpace(name)
			}
		}
		return false
	})
	return found
}

// rekeyConfigModelsForProviderRename moves configModels entries from
// oldName:modelName → newName:modelName so ResolveConfigModelServiceID keeps working.
// When newName is empty, entries under oldName are removed (provider delete).
func (gs *LocalGovernanceStore) rekeyConfigModelsForProviderRename(oldName, newName string) {
	oldName = strings.TrimSpace(oldName)
	newName = strings.TrimSpace(newName)
	if oldName == "" || oldName == newName {
		return
	}
	oldPrefix := oldName + ":"
	type movedModel struct {
		oldKey string
		model  *configstoreTables.TableModel
	}
	var moves []movedModel
	gs.configModels.Range(func(key, value interface{}) bool {
		keyStr, ok := key.(string)
		if !ok || !strings.HasPrefix(keyStr, oldPrefix) {
			return true
		}
		model, ok := value.(*configstoreTables.TableModel)
		if !ok || model == nil {
			moves = append(moves, movedModel{oldKey: keyStr})
			return true
		}
		clone := *model
		clone.ProviderName = newName
		moves = append(moves, movedModel{oldKey: keyStr, model: &clone})
		return true
	})
	for _, move := range moves {
		gs.configModels.Delete(move.oldKey)
		if newName == "" || move.model == nil {
			continue
		}
		gs.configModels.Store(fmt.Sprintf("%s:%s", newName, move.model.Name), move.model)
	}
}

// DeleteProviderInMemory removes a provider from the in-memory store (lock-free)
func (gs *LocalGovernanceStore) DeleteProviderInMemory(ctx context.Context, providerName string) {
	if providerName == "" {
		return // Nothing to delete
	}
	// Get provider to check for associated budget/rate limit
	if providerValue, exists := gs.providers.Load(providerName); exists && providerValue != nil {
		if provider, ok := providerValue.(*configstoreTables.TableProvider); ok && provider != nil {
			for _, b := range provider.Budgets {
				gs.DeleteBudget(ctx, b.ID)
			}
			for _, rl := range provider.RateLimits {
				gs.DeleteRateLimit(ctx, rl.ID)
			}
		}
	}
	gs.providers.Delete(providerName)
	// Drop stale model→service mappings keyed under this provider name.
	gs.rekeyConfigModelsForProviderRename(providerName, "")
}

// Helper functions

// updateBudgetReferences updates all VKs, teams, customers, and provider configs that reference a reset budget
func (gs *LocalGovernanceStore) updateBudgetReferences(ctx context.Context, resetBudget *configstoreTables.TableBudget) {
	budgetID := resetBudget.ID
	// Update VKs that reference this budget
	gs.virtualKeys.Range(func(key, value interface{}) bool {
		vk, ok := value.(*configstoreTables.TableVirtualKey)
		if !ok || vk == nil {
			return true // continue
		}
		needsUpdate := false
		clone := *vk

		// Check VK-level budgets
		for i, b := range clone.Budgets {
			if b.ID == budgetID {
				clone.Budgets[i] = *resetBudget
				needsUpdate = true
			}
		}
		// Check provider config budgets
		if vk.AllowedModelConfigs != nil {
			for i := range clone.AllowedModelConfigs {
				for j, b := range clone.AllowedModelConfigs[i].Budgets {
					if b.ID == budgetID {
						clone.AllowedModelConfigs[i].Budgets[j] = *resetBudget
						needsUpdate = true
					}
				}
			}
		}
		if needsUpdate {
			gs.virtualKeys.Store(key, &clone)
		}
		return true // continue
	})
}

// updateRateLimitReferences updates all VKs, teams, customers, users and provider configs that reference a reset rate limit
func (gs *LocalGovernanceStore) updateRateLimitReferences(ctx context.Context, resetRateLimit *configstoreTables.TableRateLimit) {
	resetRateLimitID := resetRateLimit.ID
	// Update VKs that reference this rate limit
	gs.virtualKeys.Range(func(key, value interface{}) bool {
		vk, ok := value.(*configstoreTables.TableVirtualKey)
		if !ok || vk == nil {
			return true // continue
		}
		needsUpdate := false
		clone := *vk

		// Check VK-level rate limits
		for i, rl := range clone.RateLimits {
			if rl.ID == resetRateLimitID {
				clone.RateLimits[i] = *resetRateLimit
				needsUpdate = true
			}
		}

		// Check provider config rate limits
		if vk.AllowedModelConfigs != nil {
			for i := range clone.AllowedModelConfigs {
				for j, rl := range clone.AllowedModelConfigs[i].RateLimits {
					if rl.ID == resetRateLimitID {
						clone.AllowedModelConfigs[i].RateLimits[j] = *resetRateLimit
						needsUpdate = true
					}
				}
			}
		}

		if needsUpdate {
			gs.virtualKeys.Store(key, &clone)
		}
		return true // continue
	})
}

// HasRoutingRules checks if there are any routing rules configured
// Quick check to determine if we need to run routing evaluation at all
func (gs *LocalGovernanceStore) HasRoutingRules(ctx context.Context) bool {
	hasAny := false
	gs.routingRules.Range(func(_, _ interface{}) bool {
		hasAny = true
		return false // stop after first entry
	})
	return hasAny
}

// GetAllRoutingRules gets all routing rules from in-memory cache
func (gs *LocalGovernanceStore) GetAllRoutingRules(ctx context.Context) []*configstoreTables.TableRoutingRule {
	var result []*configstoreTables.TableRoutingRule

	// Iterate through all cached rules
	gs.routingRules.Range(func(_, value interface{}) bool {
		rules, ok := value.([]*configstoreTables.TableRoutingRule)
		if !ok {
			return true
		}
		result = append(result, rules...)
		return true
	})

	// Sort by priority ASC (0 is highest priority, higher numbers are lower priority), then created_at ASC
	sort.Slice(result, func(i, j int) bool {
		if result[i].Priority != result[j].Priority {
			return result[i].Priority < result[j].Priority
		}
		return result[i].CreatedAt.After(result[j].CreatedAt)
	})

	return result
}

// GetScopedRoutingRules retrieves routing rules by scope and scope ID (from in-memory cache)
// Rules are already sorted by priority ASC (0 is highest priority)
func (gs *LocalGovernanceStore) GetScopedRoutingRules(ctx context.Context, scope string, scopeID string) []*configstoreTables.TableRoutingRule {
	// Build cache key: "scope:scopeID" (scopeID empty string for global)
	var key string
	if scope == "global" {
		key = "global:"
	} else {
		key = fmt.Sprintf("%s:%s", scope, scopeID)
	}

	// Load from in-memory sync.Map
	rules, ok := gs.routingRules.Load(key)
	if !ok {
		return nil
	}

	rulesList, ok := rules.([]*configstoreTables.TableRoutingRule)
	if !ok {
		return nil
	}

	// Filter by enabled and return
	var enabledRules []*configstoreTables.TableRoutingRule
	for _, rule := range rulesList {
		if rule.EnabledValue() {
			enabledRules = append(enabledRules, rule)
		}
	}

	return enabledRules
}

// GetRoutingProgram compiles a CEL expression and caches the resulting program
// Uses the singleton CEL environment for efficiency
// Returns error if compilation fails
func (gs *LocalGovernanceStore) GetRoutingProgram(ctx context.Context, rule *configstoreTables.TableRoutingRule) (cel.Program, error) {
	if rule == nil {
		return nil, fmt.Errorf("routing rule cannot be nil")
	}

	// Check cache first to avoid recompilation
	if prog, ok := gs.compiledRoutingPrograms.Load(rule.ID); ok {
		if celProg, ok := prog.(cel.Program); ok {
			return celProg, nil
		}
	}

	// Empty CEL and the reserved semantic_routing == true expression both compile
	// as "true" (always match). Semantic vs pin is decided later from the original expression.
	expr := rule.CelExpression
	if expr == "" || configstoreTables.IsSemanticRoutingCELExpression(expr) {
		expr = "true"
	}

	// Normalize header and param keys to lowercase so CEL expressions match normalized map keys
	expr = routing.NormalizeMapKeysInCEL(expr)

	// Validate expression format
	if err := routing.ValidateCELExpression(expr); err != nil {
		return nil, fmt.Errorf("invalid CEL expression: %w", err)
	}

	// Compile using singleton environment
	ast, issues := gs.routingCELEnv.Compile(expr)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("CEL compile error: %s", issues.Err().Error())
	}

	// Create program
	program, err := gs.routingCELEnv.Program(ast)
	if err != nil {
		return nil, fmt.Errorf("CEL program creation error: %w", err)
	}

	// Cache the compiled program
	gs.compiledRoutingPrograms.Store(rule.ID, program)

	return program, nil
}

// budgetUsagesForRequest collects every BudgetUsage row that governs a request: the billing
// service behind the model, the provider, the virtual key's billing user, and the account
// chain of the key's organization. An organization mapped to several accounts is skipped —
// PreLLM rejects that ambiguity, and routing must not guess which account applies.
func (gs *LocalGovernanceStore) budgetUsagesForRequest(model string, provider schemas.ModelProvider, vk *configstoreTables.TableVirtualKey) []*configstoreTables.TableBudgetUsage {
	var usages []*configstoreTables.TableBudgetUsage
	appendScope := func(match func(*configstoreTables.TableBudgetUsage) bool) {
		for _, scoped := range gs.collectBudgetUsagesByOwnerFK("Request", match) {
			usages = append(usages, scoped...)
		}
	}
	var accountIDs []string
	if vk != nil {
		accountIDs = gs.BillingAccountIDs(vk.GovernanceScopeOrgIDString())
	}
	if serviceID := gs.ResolveConfigModelServiceID(provider, model); serviceID != "" {
		appendScope(func(u *configstoreTables.TableBudgetUsage) bool {
			return u.ServiceID != nil && *u.ServiceID == serviceID && budgetAppliesToAccounts(u, accountIDs)
		})
	}
	if providerID := gs.ResolveConfigProviderID(provider); providerID != "" {
		appendScope(func(u *configstoreTables.TableBudgetUsage) bool {
			return u.ProviderID != nil && *u.ProviderID == providerID && budgetAppliesToAccounts(u, accountIDs)
		})
	}
	if vk == nil {
		return usages
	}
	if vk.UserID != nil {
		if userID := strings.TrimSpace(*vk.UserID); userID != "" {
			appendScope(func(u *configstoreTables.TableBudgetUsage) bool {
				return u.UserID != nil && *u.UserID == userID && budgetAppliesToAccounts(u, accountIDs)
			})
			if leafID := gs.orgUnitIDForUser(userID); leafID != "" {
				for _, orgUnitID := range gs.orgUnitHierarchyIDs(leafID) {
					appendScope(func(u *configstoreTables.TableBudgetUsage) bool {
						return u.OrgUnitID != nil && *u.OrgUnitID == orgUnitID && budgetAppliesToAccounts(u, accountIDs)
					})
				}
			}
		}
	}
	for _, accountID := range accountIDs {
		appendScope(func(u *configstoreTables.TableBudgetUsage) bool {
			return u.AccountID != nil && *u.AccountID == accountID
		})
	}
	return usages
}

// GetBudgetAndRateLimitStatus returns the current budget and rate limit status for provider and model combination
// Budget percentages come from BudgetUsage (billing-owned spend); rate limits come from
// governance_rate_limits. Accounts for baseline usage from remote nodes when calculating percentages
func (gs *LocalGovernanceStore) GetBudgetAndRateLimitStatus(ctx context.Context, model string, provider schemas.ModelProvider, vk *configstoreTables.TableVirtualKey, budgetBaselines map[string]float64, tokenBaselines map[string]int64, requestBaselines map[string]int64) *BudgetAndRateLimitStatus {
	// Prevent nil pointer dereferences
	if budgetBaselines == nil {
		budgetBaselines = map[string]float64{}
	}
	if tokenBaselines == nil {
		tokenBaselines = map[string]int64{}
	}
	if requestBaselines == nil {
		requestBaselines = map[string]int64{}
	}

	result := &BudgetAndRateLimitStatus{
		BudgetPercentUsed:           0,
		RateLimitTokenPercentUsed:   0,
		RateLimitRequestPercentUsed: 0,
	}

	// Check model-specific rate limits (takes precedence)
	if model != "" {
		// Check model+provider config first (most specific)
		key := fmt.Sprintf("%s:%s", model, string(provider))
		if modelValue, ok := gs.modelConfigs.Load(key); ok && modelValue != nil {
			if modelConfig, ok := modelValue.(*configstoreTables.TableModelConfig); ok && modelConfig != nil {
				applyRateLimitStatusFromSlice(gs, modelConfig.RateLimits, tokenBaselines, requestBaselines, result)
			}
		}

		// Fall back to model-only config (if exists)
		// Uses findModelOnlyConfig for cross-provider model name normalization
		if modelConfig, _ := gs.findModelOnlyConfig(ctx, model); modelConfig != nil {
			applyRateLimitStatusFromSlice(gs, modelConfig.RateLimits, tokenBaselines, requestBaselines, result)
		}
	}

	// Check global provider-specific rate limits
	providerValue, ok := gs.providers.Load(string(provider))
	if ok && providerValue != nil {
		if providerTable, ok := providerValue.(*configstoreTables.TableProvider); ok && providerTable != nil {
			applyRateLimitStatusFromSlice(gs, providerTable.RateLimits, tokenBaselines, requestBaselines, result)
		}
	}

	// Check virtual key level provider-specific rate limits
	if vk != nil {
		if vk.AllowedModelConfigs != nil {
			for _, pc := range vk.AllowedModelConfigs {
				if pc.Provider == string(provider) {
					applyRateLimitStatusFromSlice(gs, pc.RateLimits, tokenBaselines, requestBaselines, result)
					break
				}
			}
		}
		applyRateLimitStatusFromSlice(gs, vk.RateLimits, tokenBaselines, requestBaselines, result)
	}

	// Budget status comes from the BudgetUsage rows governing this request.
	applyBudgetUsageStatus(gs.budgetUsagesForRequest(model, provider, vk), budgetBaselines, result)
	return result
}

// UpdateRoutingRuleInMemory updates a routing rule in the in-memory cache
func (gs *LocalGovernanceStore) UpdateRoutingRuleInMemory(ctx context.Context, rule *configstoreTables.TableRoutingRule) error {
	if rule == nil {
		return fmt.Errorf("routing rule cannot be nil")
	}
	// First, remove the rule from ALL scopes (in case it was moved from one scope to another)
	gs.routingRules.Range(func(key, value interface{}) bool {
		rules, ok := value.([]*configstoreTables.TableRoutingRule)
		if !ok {
			return true
		}

		// Filter out the rule if it exists in this scope
		newRules := make([]*configstoreTables.TableRoutingRule, 0, len(rules))
		for _, r := range rules {
			if r.ID != rule.ID {
				newRules = append(newRules, r)
			}
		}

		// Update the scope with the filtered rules
		if len(newRules) != len(rules) {
			if len(newRules) == 0 {
				gs.routingRules.Delete(key)
			} else {
				gs.routingRules.Store(key, newRules)
			}
		}
		return true
	})
	// Build cache key for the new association
	key := rule.RoutingRulesCacheKey()
	// Load existing rules for this scope
	var rules []*configstoreTables.TableRoutingRule
	if value, ok := gs.routingRules.Load(key); ok {
		if existing, ok := value.([]*configstoreTables.TableRoutingRule); ok {
			rules = existing
		}
	}
	// Add the rule to the new scope
	rules = append(rules, rule)
	// Sort by priority ASC (0 is highest priority, higher numbers are lower priority)
	sort.Slice(rules, func(i, j int) bool {
		return rules[i].Priority < rules[j].Priority
	})
	// Store back in cache
	gs.routingRules.Store(key, rules)
	// Invalidate compiled program cache for this rule (expression may have changed)
	gs.compiledRoutingPrograms.Delete(rule.ID)
	// Recompile the program immediately to update cache with fresh compilation
	if _, err := gs.GetRoutingProgram(ctx, rule); err != nil {
		gs.logger.Warn("Failed to recompile routing program for rule %s: %v", rule.Name, err)
	}
	return nil
}

// DeleteRoutingRuleInMemory removes a routing rule from the in-memory cache
func (gs *LocalGovernanceStore) DeleteRoutingRuleInMemory(ctx context.Context, id string) error {
	// Loop over all rules and delete the one with the matching id
	gs.routingRules.Range(func(key, value interface{}) bool {
		rules, ok := value.([]*configstoreTables.TableRoutingRule)
		if !ok {
			return true
		}
		// Find and filter out the rule with matching ID
		var filteredRules []*configstoreTables.TableRoutingRule
		for _, r := range rules {
			if r.ID != id {
				filteredRules = append(filteredRules, r)
			}
		}
		// Update or delete the key
		if len(filteredRules) == 0 {
			gs.routingRules.Delete(key)
		} else {
			gs.routingRules.Store(key, filteredRules)
		}
		return true
	})
	// Invalidate compiled program cache for this rule
	gs.compiledRoutingPrograms.Delete(id)
	return nil
}
