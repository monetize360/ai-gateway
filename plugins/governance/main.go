// Package governance provides comprehensive governance plugin for Bifrost
package governance

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bytedance/sonic"
	"github.com/google/uuid"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/network"
	"github.com/maximhq/bifrost/core/providers/gemini"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/mcpcatalog"
	"github.com/maximhq/bifrost/framework/modelcatalog"
	"github.com/maximhq/bifrost/framework/tenantstore"
	"github.com/maximhq/bifrost/plugins/semanticrouter"
	"github.com/valyala/fasthttp"
)

// PluginName is the name of the governance plugin
const PluginName = "governance"

const (
	governanceRejectedContextKey schemas.BifrostContextKey = "bf-governance-rejected"

	// streamDataChunkSeenContextKey is set once a streaming attempt has emitted a data
	// chunk. After that the stream is committed to the client, so a later error is not
	// retried and must still publish usage.
	streamDataChunkSeenContextKey schemas.BifrostContextKey = "bf-governance-stream-data-chunk-seen"

	VirtualKeyPrefix = "sk-bf-"

	// testTenantID is used by InitFromStore for unit tests without a live registry.
	testTenantID = "__bifrost_test_tenant__"

	// semanticRoutingDisableHeader opts a single request out of semantic routing, so a
	// caller can pin an exact model for evals or to reproduce a misroute.
	semanticRoutingDisableHeader = "x-bf-disable-semantic-routing"

	// semanticNoSuitableModelMessage is returned when Auto / omitted-model semantic
	// routing runs but cannot commit a provider/model from the VK pool.
	semanticNoSuitableModelMessage = "Your currently configured models are not suitable for this request. Please configure a model with the required capabilities and try again."

	// inferenceUsagePublishTimeout bounds the detached Kafka publish. The worker
	// must not inherit the request deadline: that context is cancelled, and its
	// fasthttp parent is reused, as soon as the handler returns.
	inferenceUsagePublishTimeout = 5 * time.Second
)

// inferenceUsageSnapshot is everything the post-hook worker needs from a request.
// Built on the request goroutine. The worker must not retain the request context
// or the response: fasthttp clears RequestCtx as soon as the handler returns.
type inferenceUsageSnapshot struct {
	TenantID            string
	OrganizationID      string
	VirtualKeyID        string
	BillingUserID       string
	VirtualKey          string
	RequestID           string
	UserID              string
	Provider            schemas.ModelProvider
	Model               string
	RequestType         schemas.RequestType
	IsFinalChunk        bool
	PublishUsage        bool
	Success             bool
	PromptTokens        int
	CompletionTokens    int
	TotalTokens         int
	CachedInputTokens   int
	CacheCreationTokens int
	ReasoningTokens     int
	DurationMs          int64
	APILatencyMs        int64
	// BalanceUnchecked says why the request passed without a budget and wallet check; empty when it was checked.
	BalanceUnchecked string
}

// semanticNoSuitableModelHTTPResponse short-circuits Auto semantic failures so the
// chat handler does not fall through to the generic "model is required" validator.
func semanticNoSuitableModelHTTPResponse() *schemas.HTTPResponse {
	errorBody, _ := sonic.Marshal(map[string]any{
		"error": map[string]any{
			"message": semanticNoSuitableModelMessage,
			"type":    "semantic_routing_no_suitable_model",
		},
	})
	return &schemas.HTTPResponse{
		StatusCode: fasthttp.StatusBadRequest,
		Headers:    map[string]string{"Content-Type": "application/json"},
		Body:       errorBody,
	}
}

// Config is the configuration for the governance plugin
type Config struct {
	IsVkMandatory         *bool     `json:"is_vk_mandatory"`
	RequiredHeaders       *[]string `json:"required_headers"` // Pointer to live config slice; changes are reflected immediately without restart
	IsEnterprise          bool      `json:"is_enterprise"`
	DisableAutoToolInject *bool     `json:"disable_auto_tool_inject"`
	RoutingChainMaxDepth  *int      `json:"routing_chain_max_depth"` // Pointer to live config value; changes are reflected immediately without restart
	// SemanticRouting configures capability-aware semantic model selection.
	// When enabled with default_for_all, selection runs for every VK request
	// that did not match a pin rule; otherwise it runs only for semantic_routing CEL rules.
	SemanticRouting *SemanticRoutingConfig `json:"semantic_routing,omitempty"`
	RedisCache      *RedisCacheConfig      `json:"-"`
}

type InMemoryStore interface {
	GetConfiguredProviders() map[schemas.ModelProvider]configstore.ProviderConfig
	GetMCPClientsAllowingAllVirtualKeys() map[string]string // clientID → clientName
}

// tenantGovernanceComponents holds per-tenant governance runtime state.
type tenantGovernanceComponents struct {
	store    GovernanceStore
	resolver *BudgetResolver
	tracker  *UsageTracker
	engine   *RoutingEngine

	// lastServedAt is when this pod last served a request for the tenant
	// (unix nanos, written at most once per second). spendRefreshedAt is when
	// the last spend refresh for the tenant started. A tenant not served since
	// its last spend refresh is skipped: spend only matters to a pod when it
	// enforces a budget, and the watermark makes the next read catch up.
	lastServedAt     atomic.Int64
	spendRefreshedAt atomic.Int64
}

// markServed records request activity. It writes at most once per second so
// concurrent requests do not all contend on the same atomic, and always when
// the recorded time predates the last spend refresh, so the first request
// after a refresh is never missed.
func (c *tenantGovernanceComponents) markServed() {
	now := time.Now().UnixNano()
	last := c.lastServedAt.Load()
	if now-last >= int64(time.Second) || last < c.spendRefreshedAt.Load() {
		c.lastServedAt.Store(now)
	}
}

// needsSpendRefresh reports whether the tenant was served since its last
// spend refresh (or has never had one).
func (c *tenantGovernanceComponents) needsSpendRefresh() bool {
	refreshed := c.spendRefreshedAt.Load()
	return refreshed == 0 || c.lastServedAt.Load() >= refreshed
}

type tenantRefreshCall struct {
	done   chan struct{}
	loaded bool
	err    error
}

type BaseGovernancePlugin interface {
	GetName() string
	EvaluateGovernanceRequest(ctx *schemas.BifrostContext, evaluationRequest *EvaluationRequest, requestType schemas.RequestType) (*EvaluationResult, *schemas.BifrostError)
	HTTPTransportPreHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest) (*schemas.HTTPResponse, error)
	HTTPTransportPostHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, resp *schemas.HTTPResponse) error
	PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error)
	PostLLMHook(ctx *schemas.BifrostContext, result *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error)
	PreMCPHook(ctx *schemas.BifrostContext, req *schemas.BifrostMCPRequest) (*schemas.BifrostMCPRequest, *schemas.MCPPluginShortCircuit, error)
	PostMCPHook(ctx *schemas.BifrostContext, resp *schemas.BifrostMCPResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostMCPResponse, *schemas.BifrostError, error)
	Cleanup() error
	GetGovernanceStore(ctx context.Context) GovernanceStore
}

// GovernancePlugin implements the main governance plugin with hierarchical budget system
type GovernancePlugin struct {
	ctx         context.Context
	cancelFunc  context.CancelFunc
	wg          sync.WaitGroup // Track active goroutines
	cleanupOnce sync.Once      // Ensure cleanup happens only once

	registry     tenantstore.Resolver
	modelCatalog *modelcatalog.ModelCatalog
	mcpCatalog   *mcpcatalog.MCPCatalog
	logger       schemas.Logger

	inMemoryStore InMemoryStore

	tenantComponents sync.Map // string (tenantID) → *tenantGovernanceComponents
	tenantRefreshes  sync.Map // string (tenantID) → *tenantRefreshCall
	tenantInits      sync.Map // string (tenantID) → *tenantInitCall
	vkMisses         sync.Map // string (tenantID + "\x00" + vkID) → vkMissEntry
	tenantSyncOnce   sync.Once
	tenantSyncCancel context.CancelFunc
	redisCache       governanceSnapshotCache

	// streamTTFTMs stores first-chunk latency (ms) per requestID until the final
	// InferenceUsage publish. ExtraFields.Latency on the last stream chunk is total
	// duration, not TTFT.
	streamTTFTMs sync.Map // string (requestID) → int64

	cfgMutex sync.RWMutex

	isVkMandatory         *bool
	requiredHeaders       *[]string
	isEnterprise          bool
	disableAutoToolInject *bool
	routingChainMaxDepth  *int
	semanticRouting       *SemanticRoutingConfig

	// Shared vLLM-SR transport (not per-request).
	vllmsrClient  *fasthttp.Client
	vllmsrBreaker *vllmsrCircuitBreaker

	// semanticLayer2 is the in-process Preview router (plugins/semanticrouter).
	// Injected by the HTTP transport when router.mode=plugin.
	semanticLayer2 semanticrouter.Router

	// Layer 2 outcome counters (semantic_route_total{result=...} style).
	semanticRouteSelected  atomic.Uint64
	semanticRouteSkip      atomic.Uint64
	semanticRouteFailOpen  atomic.Uint64
	semanticRouteTimeout   atomic.Uint64
	semanticRoutePreviewNs atomic.Uint64
	semanticRoutePreviewN  atomic.Uint64

	// usagePublisher publishes InferenceUsage to Kafka (injected by HTTP transport).
	usagePublisher UsageEventPublisher
}

// Init initializes and returns a governance plugin instance.
//
// It wires the core components (store, resolver, tracker), performs a best-effort
// startup reset of expired limits when a persistent `configstore.ConfigStore` is
// provided, and establishes a cancellable plugin context used by background work.
//
// Behavior and defaults:
//   - Enables all governance features with optimized defaults.
//   - If `configStore` is nil, the plugin will use an in-memory LocalGovernanceStore
//     (no persistence). Init constructs a LocalGovernanceStore internally when
//     configStore is nil.
//   - If `modelCatalog` is nil, cost calculation is skipped.
//   - `config.IsVkMandatory` controls whether `x-bf-vk` is required in PreLLMHook.
//   - `inMemoryStore` is used by TransportInterceptor to validate configured providers
//     and build provider-prefixed models; it may be nil. When nil, transport-level
//     provider validation/routing is skipped and existing model strings are left
//     unchanged. This is safe and recommended when using the plugin directly from
//     the Go SDK without the HTTP transport.
//
// Parameters:
//   - ctx: base context for the plugin; a child context with cancel is created.
//   - config: plugin flags; may be nil.
//   - logger: logger used by all subcomponents.
//   - configStore: configuration store used for persistence; may be nil.
//   - governanceConfig: initial/seed governance configuration for the store.
//   - modelCatalog: optional model catalog to compute request cost.
//   - inMemoryStore: provider registry used for routing/validation in transports.
//
// Returns:
//   - *GovernancePlugin on success.
//   - error if the governance store fails to initialize.
//
// Side effects:
//   - Logs warnings when optional dependencies are missing.
//   - May perform startup resets via the usage tracker when `configStore` is non-nil.
//
// Alternative entry point:
//   - Use InitFromStore to inject a custom GovernanceStore implementation instead
//     of constructing a LocalGovernanceStore internally.
func Init(
	ctx context.Context,
	config *Config,
	logger schemas.Logger,
	registry tenantstore.Resolver,
	modelCatalog *modelcatalog.ModelCatalog,
	mcpCatalog *mcpcatalog.MCPCatalog,
	inMemoryStore InMemoryStore,
) (*GovernancePlugin, error) {
	if registry == nil {
		return nil, fmt.Errorf("tenant config registry is required")
	}
	if modelCatalog == nil {
		logger.Warn("governance plugin requires model catalog to calculate cost, all LLM cost calculations will be skipped.")
	}
	if mcpCatalog == nil {
		logger.Warn("governance plugin requires MCP catalog to calculate cost, all MCP cost calculations will be skipped.")
	}

	var isVkMandatory *bool
	var requiredHeaders *[]string
	var disableAutoToolInject *bool
	var routingChainMaxDepth *int
	var semanticRouting *SemanticRoutingConfig
	if config != nil {
		isVkMandatory = config.IsVkMandatory
		requiredHeaders = config.RequiredHeaders
		disableAutoToolInject = config.DisableAutoToolInject
		routingChainMaxDepth = config.RoutingChainMaxDepth
		semanticRouting = config.SemanticRouting
	}
	if routingChainMaxDepth == nil {
		defaultDepth := DefaultRoutingChainMaxDepth
		routingChainMaxDepth = &defaultDepth
	}
	if semanticRouting != nil {
		if err := semanticRouting.validateAndNormalizeSemanticRouting(logger); err != nil {
			return nil, err
		}
		if err := semanticRouting.loadModelOverridesFromFile(); err != nil {
			return nil, fmt.Errorf("semantic routing model overrides file: %w", err)
		}
	}

	ctx, cancelFunc := context.WithCancel(ctx)
	plugin := &GovernancePlugin{
		ctx:                   ctx,
		cancelFunc:            cancelFunc,
		registry:              registry,
		modelCatalog:          modelCatalog,
		mcpCatalog:            mcpCatalog,
		logger:                logger,
		isVkMandatory:         isVkMandatory,
		cfgMutex:              sync.RWMutex{},
		requiredHeaders:       requiredHeaders,
		isEnterprise:          config != nil && config.IsEnterprise,
		disableAutoToolInject: disableAutoToolInject,
		routingChainMaxDepth:  routingChainMaxDepth,
		semanticRouting:       semanticRouting,
		inMemoryStore:         inMemoryStore,
	}
	plugin.initVLLMSRTransport()
	if config != nil && config.RedisCache != nil {
		cache, cacheErr := newRedisGovernanceCache(*config.RedisCache, logger)
		if cacheErr != nil {
			return nil, fmt.Errorf("initialize governance Redis cache: %w", cacheErr)
		}
		plugin.redisCache = cache
	}
	return plugin, nil
}

// StartRedisGovernanceCache subscribes to MPilot's committed configuration
// updates. Every warm tenant replaces its in-memory snapshot directly from
// Redis, keeping all gateway instances coherent without request-path database
// reads. Cold tenants remain cold until their first authenticated request.
//
// reconcileInterval > 0 also starts a loop that compares each warm tenant's
// applied version with Redis (one MGET), so a notification lost during a
// reconnect or failover is applied within one interval instead of never.
func (p *GovernancePlugin) StartRedisGovernanceCache(reconcileInterval time.Duration) {
	if p == nil || p.redisCache == nil {
		return
	}
	p.redisCache.start(p.ctx, func(tenantID string, version int64) {
		raw, ok := p.tenantComponents.Load(tenantID)
		if !ok {
			return
		}
		comp, ok := raw.(*tenantGovernanceComponents)
		if !ok || comp == nil {
			return
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.refreshTenantToVersion(tenantID, comp, version)
		}()
	})
	if reconcileInterval > 0 {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			ticker := time.NewTicker(reconcileInterval)
			defer ticker.Stop()
			for {
				select {
				case <-p.ctx.Done():
					return
				case <-ticker.C:
					p.reconcileRedisVersions()
				}
			}
		}()
	}
	p.logger.Info("tenant governance Redis cache subscriber started (reconcile=%s)", reconcileInterval)
}

func (p *GovernancePlugin) HasRedisGovernanceCache() bool {
	return p != nil && p.redisCache != nil
}

// InitFromStore initializes and returns a governance plugin instance with a custom store.
//
// This constructor allows providing a custom GovernanceStore implementation instead of
// creating a new LocalGovernanceStore. Use this when you need to:
//   - Inject a custom store implementation for testing
//   - Use a pre-configured store instance
//   - Integrate with non-standard storage backends
//
// Parameters are the same as Init, except governanceConfig is replaced by governanceStore.
// The governanceStore must not be nil, or an error is returned.
//
// See Init documentation for details on other parameters and behavior.
func InitFromStore(
	ctx context.Context,
	config *Config,
	logger schemas.Logger,
	governanceStore GovernanceStore,
	configStore configstore.ConfigStore,
	modelCatalog *modelcatalog.ModelCatalog,
	mcpCatalog *mcpcatalog.MCPCatalog,
	inMemoryStore InMemoryStore,
) (*GovernancePlugin, error) {
	if configStore == nil {
		logger.Warn("governance plugin requires config store to persist data, running in memory only mode")
	}
	if modelCatalog == nil {
		logger.Warn("governance plugin requires model catalog to calculate cost, all cost calculations will be skipped.")
	}
	if mcpCatalog == nil {
		logger.Warn("governance plugin requires MCP catalog to calculate cost, all MCP cost calculations will be skipped.")
	}
	if governanceStore == nil {
		return nil, fmt.Errorf("governance store is nil")
	}
	// Handle nil config - use safe defaults
	var isVkMandatory *bool
	var requiredHeaders *[]string
	var disableAutoToolInject *bool
	var routingChainMaxDepth *int
	var semanticRouting *SemanticRoutingConfig
	if config != nil {
		isVkMandatory = config.IsVkMandatory
		requiredHeaders = config.RequiredHeaders
		disableAutoToolInject = config.DisableAutoToolInject
		routingChainMaxDepth = config.RoutingChainMaxDepth
		semanticRouting = config.SemanticRouting
	}
	if routingChainMaxDepth == nil {
		defaultDepth := DefaultRoutingChainMaxDepth
		routingChainMaxDepth = &defaultDepth
	}
	if semanticRouting != nil {
		if err := semanticRouting.validateAndNormalizeSemanticRouting(logger); err != nil {
			return nil, err
		}
		if err := semanticRouting.loadModelOverridesFromFile(); err != nil {
			return nil, fmt.Errorf("semantic routing model overrides file: %w", err)
		}
	}
	resolver := NewBudgetResolver(governanceStore, modelCatalog, logger, inMemoryStore)
	tracker := NewUsageTracker(ctx, governanceStore, resolver, configStore, logger)
	engine, err := NewRoutingEngine(governanceStore, logger, routingChainMaxDepth)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize routing engine: %w", err)
	}
	// Perform startup reset check for any expired limits from downtime
	// Use distributed lock to prevent race condition when multiple instances boot simultaneously
	if configStore != nil {
		lockManager := configstore.NewDistributedLockManager(configStore, logger, configstore.WithDefaultTTL(30*time.Second))
		lock, err := lockManager.NewLock("governance_startup_reset")
		if err != nil {
			logger.Warn("failed to create governance startup reset lock: %v", err)
		} else if err := lock.Lock(ctx); err != nil {
			logger.Warn("failed to acquire governance startup reset lock, skipping startup reset: %v", err)
		} else {
			defer lock.Unlock(ctx)
			if err := tracker.PerformStartupResets(ctx); err != nil {
				logger.Warn("startup reset failed: %v", err)
				// Continue initialization even if startup reset fails (non-critical)
			}
		}
	}
	ctx, cancelFunc := context.WithCancel(ctx)
	plugin := &GovernancePlugin{
		ctx:                   ctx,
		cancelFunc:            cancelFunc,
		modelCatalog:          modelCatalog,
		mcpCatalog:            mcpCatalog,
		logger:                logger,
		inMemoryStore:         inMemoryStore,
		isVkMandatory:         isVkMandatory,
		cfgMutex:              sync.RWMutex{},
		requiredHeaders:       requiredHeaders,
		isEnterprise:          config != nil && config.IsEnterprise,
		disableAutoToolInject: disableAutoToolInject,
		routingChainMaxDepth:  routingChainMaxDepth,
		semanticRouting:       semanticRouting,
	}
	plugin.tenantComponents.Store(testTenantID, &tenantGovernanceComponents{
		store:    governanceStore,
		resolver: resolver,
		tracker:  tracker,
		engine:   engine,
	})
	plugin.initVLLMSRTransport()
	return plugin, nil
}

// SetSemanticLayer2 injects the in-process semantic-router Preview implementation.
// Called by the HTTP transport after both plugins are initialized.
func (p *GovernancePlugin) SetSemanticLayer2(r semanticrouter.Router) {
	if p == nil {
		return
	}
	p.semanticLayer2 = r
}

// layer2Enabled reports whether Layer 2 can run (HTTP sidecar or in-process plugin).
func (p *GovernancePlugin) layer2Enabled(cfg *SemanticRoutingConfig) bool {
	if cfg == nil || cfg.Router == nil || !cfg.Router.enabled() {
		return false
	}
	switch cfg.Router.resolvedMode() {
	case routerModePlugin:
		return p.semanticLayer2 != nil
	case routerModeHTTP:
		return cfg.Router.httpEnabled()
	default:
		return cfg.Router.httpEnabled() || p.semanticLayer2 != nil
	}
}

// GetName returns the name of the plugin
func (p *GovernancePlugin) GetName() string {
	return PluginName
}

func (p *GovernancePlugin) getComponentsForContext(ctx context.Context) *tenantGovernanceComponents {
	if p == nil {
		return nil
	}
	tenantID, _ := ctx.Value(schemas.BifrostContextKeyTenantID).(string)
	if tenantID == "" {
		if p.registry == nil {
			tenantID = testTenantID
		} else {
			return nil
		}
	}
	if raw, ok := p.tenantComponents.Load(tenantID); ok {
		if comp, ok := raw.(*tenantGovernanceComponents); ok && comp != nil {
			return comp
		}
	}
	configStore := p.registry.GetStoreFromContext(ctx)
	if configStore == nil {
		p.logger.Warn("no config store for tenant %s", tenantID)
		return nil
	}
	return p.initTenantGovernanceComponents(ctx, tenantID, configStore)
}

func (p *GovernancePlugin) getStoreAndResolverForContext(ctx context.Context) (GovernanceStore, *BudgetResolver) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return nil, nil
	}
	return comp.store, comp.resolver
}

// ResolvePrepaidFunding returns the account and wallet rating debits when orgID uses provider/model.
// prepaid is false when the billing account is postpaid, so there is no wallet to hold funds on.
func (p *GovernancePlugin) ResolvePrepaidFunding(ctx context.Context, orgID, provider, model string) (accountID, walletID string, prepaid bool, err error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil || comp.store == nil {
		return "", "", false, fmt.Errorf("governance data is not loaded for this tenant")
	}
	serviceID := comp.store.ResolveConfigModelServiceID(schemas.ModelProvider(provider), model)
	return comp.store.ResolvePrepaidWallet(orgID, serviceID)
}

// SetUsageEventPublisher injects the Kafka InferenceUsage publisher (HTTP transport).
// Nil disables publish; failures are logged only and never fail the LLM path.
func (p *GovernancePlugin) SetUsageEventPublisher(publisher UsageEventPublisher) {
	if p == nil {
		return
	}
	p.usagePublisher = publisher
	p.tenantComponents.Range(func(_, value any) bool {
		comp, ok := value.(*tenantGovernanceComponents)
		if ok && comp != nil && comp.tracker != nil {
			comp.tracker.SetAlertPublisher(publisher)
		}
		return true
	})
}

// UpdateEnforceAuthOnInference updates the enforce auth on inference config
func (p *GovernancePlugin) UpdateEnforceAuthOnInference(enforceAuthOnInference bool) {
	p.cfgMutex.Lock()
	defer p.cfgMutex.Unlock()
	p.isVkMandatory = new(enforceAuthOnInference)
}

// HTTPTransportPreHook intercepts requests before they are processed (governance decision point)
// It modifies the request in-place and returns nil to continue, or an HTTPResponse to short-circuit.
// Optimized to skip unnecessary operations: only unmarshals/marshals when needed
func (p *GovernancePlugin) HTTPTransportPreHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest) (*schemas.HTTPResponse, error) {
	virtualKeyValue := VirtualKeyIDFromBifrostContext(ctx)
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return nil, nil
	}
	hasRoutingRules := comp.store.HasRoutingRules(ctx)

	if strings.Contains(req.Path, "passthrough") {
		return nil, nil
	}

	// If no virtual key and no routing rules configured, skip all processing
	if virtualKeyValue == nil && !hasRoutingRules {
		return nil, nil
	}

	// If no body, check if the request carries a model via query params (e.g. realtime
	// WebSocket upgrades: GET /v1/realtime?model=... or Azure preview ?deployment=...)
	// or if large payload mode is active.
	// For query-param-based models we build a synthetic payload so routing rules and VK
	// load-balancing can rewrite provider/model, then propagate changes back to the query.
	if len(req.Body) == 0 {
		if modelParam := realtimeModelQueryParam(req); modelParam != "" {
			return p.governRealtimeQueryParam(ctx, req, virtualKeyValue, hasRoutingRules)
		}
		isLargePayload, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMode).(bool)
		if !isLargePayload {
			return nil, nil
		}
		return p.governLargePayload(ctx, req, virtualKeyValue, hasRoutingRules)
	}

	// Only unmarshal if we have VK or routing rules
	var payload map[string]any
	var virtualKey *configstoreTables.TableVirtualKey
	var ok bool
	var needsMarshal bool

	contentType := req.CaseInsensitiveHeaderLookup("Content-Type")
	lowerCT := strings.ToLower(contentType)
	// Strip parameters (e.g., "; charset=utf-8") for clean media type comparison
	mediaType := lowerCT
	if idx := strings.IndexByte(mediaType, ';'); idx >= 0 {
		mediaType = strings.TrimSpace(mediaType[:idx])
	}
	isMultipart := strings.HasPrefix(mediaType, "multipart/form-data")
	isJSON := mediaType == "" || mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")

	if !isMultipart && !isJSON {
		// Non-parseable body (e.g., application/sdp for WebRTC signaling) — skip governance
		return nil, nil
	}

	var err error
	if isMultipart {
		payload, err = network.ParseMultipartFormFields(contentType, req.Body)
		if err != nil {
			p.logger.Warn("failed to parse multipart form in governance plugin: %v", err)
			return nil, nil
		}
	} else {
		err = sonic.Unmarshal(req.Body, &payload)
		if err != nil {
			p.logger.Error("failed to unmarshal request body: %v", err)
			return nil, nil
		}
	}

	// Process virtual key if provided
	if virtualKeyValue != nil {
		virtualKey, ok = comp.store.GetVirtualKey(ctx, *virtualKeyValue)
		if !ok || virtualKey == nil || !virtualKey.IsActiveValue() {
			return nil, nil
		}
	}

	// Attach org context from the virtual key
	if virtualKey != nil {
		stampVirtualKeyOrgContext(ctx, virtualKey)
	}

	// Stamp source provider/model IDs from the original request model (before routing/LB).
	if modelStr, ok := payload["model"].(string); ok && modelStr != "" {
		provider, model := schemas.ParseModelString(modelStr, "")
		stampRoutingSourceModelIDsContext(ctx, comp.store, provider, model)
	}

	//1. Apply routing rules only if we have rules or matched decision
	var routingDecision *RoutingDecision
	if hasRoutingRules {
		var err error
		payload, routingDecision, err = p.applyRoutingRules(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
		// Block the request if the matched routing rule is a cost ceiling rule
		if routingDecision != nil && routingDecision.Block {
			blockMsg := fmt.Sprintf("Request blocked by routing rule '%s': model %s blocked by cost ceiling policy",
				routingDecision.MatchedRuleName, routingDecision.Model)
			p.logger.Info("[HTTPTransport] %s (rule_id=%s)", blockMsg, routingDecision.MatchedRuleID)
			errorBody, _ := sonic.Marshal(map[string]any{
				"error": map[string]any{
					"message": blockMsg,
					"type":    "routing_rule_blocked",
				},
			})
			return &schemas.HTTPResponse{
				StatusCode: 403,
				Headers:    map[string]string{"Content-Type": "application/json"},
				Body:       errorBody,
			}, nil
		}
		// Mark for marshal if a routing rule matched (pin / cost ceiling already applied)
		if routingDecision != nil && !routingDecision.IsSemanticRouting() {
			needsMarshal = true
		}
	}

	//2. Semantic routing — only when a matching rule asked for it (cel_expression
	// semantic_routing == true), when default_for_all is on, or when the request omitted
	// model. No matching CEL rule keeps the requested model for load balancing.
	_, hasIncomingModel := resolveRoutedModel(ctx, req, payload)
	if run, preferenceOverride, handoff := p.shouldApplySemanticRouting(ctx, virtualKey, routingDecision, hasIncomingModel); run {
		p.logSemantic(ctx, schemas.LogLevelInfo, "0/handoff: %s (vk=%q)", handoff, virtualKey.Name)
		var routed bool
		payload, routed = p.applySemanticRouting(ctx, req, payload, virtualKey, preferenceOverride)
		if routed {
			needsMarshal = true
		} else if !hasIncomingModel && !semanticRoutingOptedOut(req) {
			// AutoMode: semantic ran but could not select a model. Stop here with a
			// clear capability/pool error instead of falling through to "model is required".
			p.logSemantic(ctx, schemas.LogLevelWarn, "Auto semantic routing did not select a model; rejecting request")
			return semanticNoSuitableModelHTTPResponse(), nil
		} else {
			p.logSemantic(ctx, schemas.LogLevelInfo, "Did not rewrite the model; continuing to load balancing")
		}
	}

	// Process virtual key if provided
	if virtualKey != nil {
		//3. Load balance provider
		payload, err = p.loadBalanceProvider(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
		//4. Add MCP tools only when auto-inject is enabled and header not already set by the caller
		p.cfgMutex.RLock()
		autoInjectDisabled := p.disableAutoToolInject != nil && *p.disableAutoToolInject
		p.cfgMutex.RUnlock()
		if !autoInjectDisabled {
			// Treat an explicitly-present (even empty) x-bf-mcp-include-tools header as "present"
			// so that callers can block auto-injection by sending an empty header value.
			headerPresent := false
			for k := range req.Headers {
				if strings.EqualFold(k, "x-bf-mcp-include-tools") {
					headerPresent = true
					break
				}
			}
			if !headerPresent {
				req.Headers, err = p.addMCPIncludeTools(req.Headers, virtualKey)
				if err != nil {
					p.logger.Error("failed to add MCP include tools: %v", err)
					return nil, nil
				}
			}
		}
		needsMarshal = true
	}

	// Only marshal if something changed (VK processing or routing decision matched)
	if needsMarshal {
		if err := network.SerializePayloadToRequest(req, payload, isMultipart, contentType); err != nil {
			p.logger.Error("failed to serialize request body in governance plugin: %v", err)
			return nil, nil
		}
	}

	return nil, nil
}

// governLargePayload handles read-only governance for large payload requests.
// The request body is streaming and cannot be modified, so we build a synthetic payload
// from pre-extracted metadata and run VK validation, routing rules, and load balancing.
// Any model changes are propagated via the metadata in context (not body rewriting).
func (p *GovernancePlugin) governLargePayload(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, virtualKeyValue *string, hasRoutingRules bool) (*schemas.HTTPResponse, error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return nil, nil
	}
	metadata, _ := ctx.Value(schemas.BifrostContextKeyLargePayloadMetadata).(*schemas.LargePayloadMetadata)
	if metadata == nil || metadata.Model == "" {
		return nil, nil
	}

	// Build synthetic payload from metadata — only the model field is needed
	payload := map[string]any{
		"model": metadata.Model,
	}
	originalModel := metadata.Model

	// Process virtual key if provided
	var virtualKey *configstoreTables.TableVirtualKey
	if virtualKeyValue != nil {
		vk, ok := comp.store.GetVirtualKey(ctx, *virtualKeyValue)
		if !ok || vk == nil || !vk.IsActiveValue() {
			return nil, nil
		}
		virtualKey = vk
	}

	// Attach org context from the virtual key
	if virtualKey != nil {
		stampVirtualKeyOrgContext(ctx, virtualKey)
	}

	provider, model := schemas.ParseModelString(originalModel, "")
	stampRoutingSourceModelIDsContext(ctx, comp.store, provider, model)

	// Apply routing rules (read-only: decisions still affect downstream evaluation)
	var routingDecision *RoutingDecision
	if hasRoutingRules {
		var err error
		payload, routingDecision, err = p.applyRoutingRules(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
		if routingDecision != nil && routingDecision.Block {
			blockMsg := fmt.Sprintf("Request blocked by routing rule '%s': model %s blocked by cost ceiling policy",
				routingDecision.MatchedRuleName, routingDecision.Model)
			p.logger.Info("[HTTPTransport] %s (rule_id=%s)", blockMsg, routingDecision.MatchedRuleID)
			errorBody, _ := sonic.Marshal(map[string]any{
				"error": map[string]any{
					"message": blockMsg,
					"type":    "routing_rule_blocked",
				},
			})
			return &schemas.HTTPResponse{
				StatusCode: 403,
				Headers:    map[string]string{"Content-Type": "application/json"},
				Body:       errorBody,
			}, nil
		}
	}

	_, hasIncomingModel := resolveRoutedModel(ctx, req, payload)
	if run, preferenceOverride, handoff := p.shouldApplySemanticRouting(ctx, virtualKey, routingDecision, hasIncomingModel); run {
		p.logSemantic(ctx, schemas.LogLevelInfo, "0/handoff: %s (vk=%q)", handoff, virtualKey.Name)
		payload, _ = p.applySemanticRouting(ctx, req, payload, virtualKey, preferenceOverride)
	}

	// Process virtual key: load balance + MCP tool headers
	if virtualKey != nil {
		var err error
		payload, err = p.loadBalanceProvider(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
		// MCP tool headers — apply the same auto-inject guard as the normal path:
		// skip when DisableAutoToolInject is set or the caller already sent the header.
		p.cfgMutex.RLock()
		autoInjectDisabled := p.disableAutoToolInject != nil && *p.disableAutoToolInject
		p.cfgMutex.RUnlock()
		if !autoInjectDisabled {
			headerPresent := false
			for k := range req.Headers {
				if strings.EqualFold(k, "x-bf-mcp-include-tools") {
					headerPresent = true
					break
				}
			}
			if !headerPresent {
				req.Headers, err = p.addMCPIncludeTools(req.Headers, virtualKey)
				if err != nil {
					p.logger.Error("failed to add MCP include tools: %v", err)
					return nil, nil
				}
			}
		}
	}

	// Propagate model changes to metadata so downstream hydration picks up
	// the load-balanced/routed model (e.g., provider prefix added by LB).
	if newModel, ok := payload["model"].(string); ok && newModel != originalModel {
		metadata.Model = newModel
	}

	// No body serialization — large payload body streams through unchanged
	return nil, nil
}

// realtimeModelQueryParam returns the query parameter used as the realtime model selector.
// Azure preview realtime uses `deployment`, while GA/OpenAI-compatible paths use `model`.
func realtimeModelQueryParam(req *schemas.HTTPRequest) string {
	if req == nil || req.Query == nil {
		return ""
	}
	if modelParam := req.Query["model"]; modelParam != "" {
		return modelParam
	}
	return req.Query["deployment"]
}

// governRealtimeQueryParam handles governance for bodyless realtime requests
// (e.g. WebSocket upgrade GET /v1/realtime?model=... or Azure preview
// /realtime?deployment=...) where the model lives in a query parameter instead
// of the JSON body. We build a synthetic payload so routing rules and VK
// load-balancing can evaluate normally, then propagate any model rewrite back
// to the original query param for the downstream handler to pick up.
func (p *GovernancePlugin) governRealtimeQueryParam(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, virtualKeyValue *string, hasRoutingRules bool) (*schemas.HTTPResponse, error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return nil, nil
	}
	modelQueryKey := "model"
	modelParam := req.Query[modelQueryKey]
	if modelParam == "" {
		modelQueryKey = "deployment"
		modelParam = req.Query[modelQueryKey]
	}
	if modelParam == "" {
		return nil, nil
	}

	payload := map[string]any{
		"model": modelParam,
	}
	originalModel := modelParam

	// Process virtual key if provided
	var virtualKey *configstoreTables.TableVirtualKey
	if virtualKeyValue != nil {
		vk, ok := comp.store.GetVirtualKey(ctx, *virtualKeyValue)
		if !ok || vk == nil || !vk.IsActiveValue() {
			return nil, nil
		}
		virtualKey = vk
	}

	// Attach org context from the virtual key
	if virtualKey != nil {
		stampVirtualKeyOrgContext(ctx, virtualKey)
	}

	provider, model := schemas.ParseModelString(originalModel, "")
	stampRoutingSourceModelIDsContext(ctx, comp.store, provider, model)

	// Apply routing rules
	var routingDecision *RoutingDecision
	if hasRoutingRules {
		var err error
		payload, routingDecision, err = p.applyRoutingRules(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
		if routingDecision != nil && routingDecision.Block {
			blockMsg := fmt.Sprintf("Request blocked by routing rule '%s': model %s blocked by cost ceiling policy",
				routingDecision.MatchedRuleName, routingDecision.Model)
			p.logger.Info("[HTTPTransport] %s (rule_id=%s)", blockMsg, routingDecision.MatchedRuleID)
			errorBody, _ := sonic.Marshal(map[string]any{
				"error": map[string]any{
					"message": blockMsg,
					"type":    "routing_rule_blocked",
				},
			})
			return &schemas.HTTPResponse{
				StatusCode: 403,
				Headers:    map[string]string{"Content-Type": "application/json"},
				Body:       errorBody,
			}, nil
		}
	}

	_, hasIncomingModel := resolveRoutedModel(ctx, req, payload)
	if run, preferenceOverride, handoff := p.shouldApplySemanticRouting(ctx, virtualKey, routingDecision, hasIncomingModel); run {
		p.logSemantic(ctx, schemas.LogLevelInfo, "0/handoff: %s (vk=%q)", handoff, virtualKey.Name)
		var routed bool
		payload, routed = p.applySemanticRouting(ctx, req, payload, virtualKey, preferenceOverride)
		if !routed && !hasIncomingModel && !semanticRoutingOptedOut(req) {
			p.logSemantic(ctx, schemas.LogLevelWarn, "Auto semantic routing did not select a model; rejecting realtime request")
			return semanticNoSuitableModelHTTPResponse(), nil
		}
	}

	// Process virtual key: load balance provider
	if virtualKey != nil {
		var err error
		payload, err = p.loadBalanceProvider(ctx, req, payload, virtualKey)
		if err != nil {
			return nil, err
		}
	}

	// Propagate model changes back to the original query param so the downstream
	// realtime handler sees the routed/load-balanced model.
	if newModel, ok := payload["model"].(string); ok && newModel != originalModel {
		req.Query[modelQueryKey] = newModel
	}

	return nil, nil
}

// HTTPTransportPostHook intercepts requests after they are processed (governance decision point)
// It modifies the response in-place and returns nil to continue
func (p *GovernancePlugin) HTTPTransportPostHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, resp *schemas.HTTPResponse) error {
	return nil
}

// HTTPTransportStreamChunkHook passes through streaming chunks unchanged
func (p *GovernancePlugin) HTTPTransportStreamChunkHook(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, chunk *schemas.BifrostStreamChunk) (*schemas.BifrostStreamChunk, error) {
	return chunk, nil
}

// loadBalanceProvider loads balances the provider for the request
// Parameters:
//   - req: The HTTP request
//   - body: The request body
//   - virtualKey: The virtual key configuration
//
// Returns:
//   - map[string]any: The updated request body
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) loadBalanceProvider(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, body map[string]any, virtualKey *configstoreTables.TableVirtualKey) (map[string]any, error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return body, nil
	}
	resolved, ok := resolveRoutedModel(ctx, req, body)
	if !ok {
		return body, nil
	}
	modelStr := resolved.Model
	isGeminiPath, isBedrockPath, genaiRequestSuffix := resolved.IsGeminiPath, resolved.IsBedrockPath, resolved.GenAISuffix

	// Check if model already has provider prefix (contains "/")
	if strings.Contains(modelStr, "/") {
		provider, _ := schemas.ParseModelString(modelStr, "")
		// Checking valid provider when store is available; if store is nil,
		// assume the prefixed model should be left unchanged.
		if p.inMemoryStore != nil {
			if _, ok := p.inMemoryStore.GetConfiguredProviders()[provider]; ok {
				return body, nil
			}
		} else {
			return body, nil
		}
	}

	ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Load balancing provider for model %s", modelStr))

	// Get provider configs for this virtual key
	providerConfigs := virtualKey.AllowedModelConfigs
	if len(providerConfigs) == 0 {
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelWarn, fmt.Sprintf("No provider configs on virtual key %s for model %s, skipping load balancing", virtualKey.Name, modelStr))
		// No provider configs, continue without modification
		return body, nil
	}

	var configuredProviders []string
	for _, pc := range providerConfigs {
		configuredProviders = append(configuredProviders, pc.Provider)
	}
	p.logger.Debug("[Governance] Virtual key has %d provider configs: %v", len(providerConfigs), configuredProviders)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Load balancing model %s across %d configured providers: %v", modelStr, len(providerConfigs), configuredProviders))

	// Pre-pass: if any config for a provider blacklists the model, that provider is fully blocked.
	blacklistedProviders := make(map[string]bool)
	for _, config := range providerConfigs {
		if isModelBlockedByList(config.BlacklistedModels, modelStr) {
			blacklistedProviders[config.Provider] = true
		}
	}

	allowedProviderConfigs := make([]configstoreTables.TableAllowedModelConfig, 0)
	for _, config := range providerConfigs {
		// Blacklist check wins over allowlist (same as provider-key enforcement)
		if blacklistedProviders[config.Provider] {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Provider %s excluded: model %s is blacklisted", config.Provider, modelStr))
			continue
		}

		// Delegate model allowance check to model catalog
		// This handles all cross-provider logic (OpenRouter, Vertex, Groq, Bedrock)
		// and provider-prefixed allowed_models entries
		isProviderAllowed := false
		if p.modelCatalog != nil && p.inMemoryStore != nil {
			provider := schemas.ModelProvider(config.Provider)
			providerConfig, ok := p.inMemoryStore.GetConfiguredProviders()[provider]
			providerConfigPtr := &providerConfig
			if !ok {
				providerConfigPtr = nil
			}
			isProviderAllowed = p.modelCatalog.IsModelAllowedForProvider(provider, modelStr, providerConfigPtr, config.AllowedModels)
		} else {
			// Fallback when model catalog is not available: simple string matching
			// ["*"] = allow all models; [] = deny all models
			isProviderAllowed = config.AllowedModels.IsAllowed(modelStr)
		}

		if isProviderAllowed {
			// Check if the provider's budget or rate limits are violated using resolver helper methods
			if comp.resolver.isProviderBudgetViolated(ctx, virtualKey, config) {
				ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Provider %s excluded: budget limit violated", config.Provider))
				continue
			}
			if comp.resolver.isProviderRateLimitViolated(ctx, virtualKey, config) {
				ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Provider %s excluded: rate limit violated", config.Provider))
				continue
			}
			allowedProviderConfigs = append(allowedProviderConfigs, config)
		} else {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Provider %s excluded: model %s not in allowed models list", config.Provider, modelStr))
		}
	}

	var allowedProviders []string
	for _, pc := range allowedProviderConfigs {
		allowedProviders = append(allowedProviders, pc.Provider)
	}
	p.logger.Debug("[Governance] Allowed providers after filtering: %v", allowedProviders)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Allowed providers after filtering: %v", allowedProviders))

	if len(allowedProviderConfigs) == 0 {
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("No eligible providers remaining after filtering for model %s, skipping load balancing", modelStr))
		// TODO: Send proper error if (overall VK budget/rate limit) or (all provider budgets/rate limits) are violated
		// No allowed provider configs, continue without modification
		return body, nil
	}
	// Separate providers with weight set (participate in routing) from those without (nil weight = excluded from routing)
	weightedConfigs := make([]configstoreTables.TableAllowedModelConfig, 0, len(allowedProviderConfigs))
	for _, config := range allowedProviderConfigs {
		if config.Weight != nil {
			weightedConfigs = append(weightedConfigs, config)
		}
	}

	var selectedProvider schemas.ModelProvider

	if len(weightedConfigs) > 0 {
		// Weighted random selection from providers that have weight set
		totalWeight := 0.0
		for _, config := range weightedConfigs {
			totalWeight += getWeight(config.Weight)
		}
		// Generate random number between 0 and totalWeight
		randomValue := rand.Float64() * totalWeight
		// Select provider based on weighted random selection
		currentWeight := 0.0
		for _, config := range weightedConfigs {
			currentWeight += getWeight(config.Weight)
			if randomValue <= currentWeight {
				selectedProvider = schemas.ModelProvider(config.Provider)
				break
			}
		}
		// Fallback: if no provider was selected (shouldn't happen but guard against FP issues)
		if selectedProvider == "" {
			selectedProvider = schemas.ModelProvider(weightedConfigs[0].Provider)
		}
	} else {
		// No providers have weight set
		return body, nil
	}

	p.logger.Debug("[governance] Selected provider: %s", selectedProvider)
	ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Selected provider %s for model %s (from %d eligible: %v)", selectedProvider, modelStr, len(allowedProviderConfigs), allowedProviders))

	// The body path uses the provider-native slug; the genai/bedrock path params keep
	// the incoming model as-is, matching how their pre-callbacks re-parse it.
	writtenModel := modelStr
	if !isGeminiPath && !isBedrockPath && p.modelCatalog != nil {
		refinedModel, err := p.modelCatalog.RefineModelForProvider(selectedProvider, modelStr)
		if err != nil {
			return body, err
		}
		writtenModel = refinedModel
	}
	writeModelBack(ctx, body, isGeminiPath, isBedrockPath, selectedProvider, writtenModel, genaiRequestSuffix)

	// Append governance to routing engines used
	schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineGovernance)

	// Use the same candidate set that was used for primary selection
	fallbackConfigs := weightedConfigs
	if _, hasFallbacks := body["fallbacks"]; !hasFallbacks && len(fallbackConfigs) > 1 {
		// Sort fallback configs by weight (descending)
		sort.Slice(fallbackConfigs, func(i, j int) bool {
			return getWeight(fallbackConfigs[i].Weight) > getWeight(fallbackConfigs[j].Weight)
		})

		// Filter out the selected provider and create fallbacks array
		fallbacks := make([]string, 0, len(fallbackConfigs)-1)
		for _, config := range fallbackConfigs {
			if config.Provider != string(selectedProvider) {
				var err error
				refinedModel := modelStr
				if p.modelCatalog != nil {
					refinedModel, err = p.modelCatalog.RefineModelForProvider(schemas.ModelProvider(config.Provider), modelStr)
					if err != nil {
						// Skip fallback if model refinement fails
						p.logger.Warn("failed to refine model for fallback, skipping fallback in governance plugin: %v", err)
						continue
					}
				}
				fallbacks = append(fallbacks, string(schemas.ModelProvider(config.Provider))+"/"+refinedModel)
			}
		}

		if setFallbacksIfAbsent(body, fallbacks) {
			ctx.AppendRoutingEngineLog(schemas.RoutingEngineGovernance, schemas.LogLevelInfo, fmt.Sprintf("Added %d fallback providers: %v", len(fallbacks), fallbacks))
		}
	}

	return body, nil
}

// applyRoutingRules evaluates routing rules and returns both the modified payload AND the routing decision
// This allows the caller to determine if marshaling is necessary (only if decision != nil or payload changed)
// Parameters:
//   - ctx: Bifrost context
//   - req: HTTP request
//   - body: Request body (may be modified if routing rule matches)
//   - virtualKey: Virtual key configuration (may be nil)
//
// Returns:
//   - map[string]any: The potentially modified request body
//   - *RoutingDecision: The matched routing decision (nil if no rule matched)
//   - error: Any error that occurred during evaluation
func (p *GovernancePlugin) applyRoutingRules(ctx *schemas.BifrostContext, req *schemas.HTTPRequest, body map[string]any, virtualKey *configstoreTables.TableVirtualKey) (map[string]any, *RoutingDecision, error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return body, nil, nil
	}
	// Check if the request has a model field
	modelValue, hasModel := body["model"]
	isGeminiPath := strings.Contains(req.Path, "/genai")
	isBedrockPath := strings.Contains(req.Path, "/bedrock")
	if !hasModel {
		// For genai integration, model is present in URL path
		if isGeminiPath {
			modelValue = req.CaseInsensitivePathParamLookup("model")
		} else if isBedrockPath {
			// For bedrock integration, model is present in URL path as modelId
			rawModelID := req.CaseInsensitivePathParamLookup("modelId")
			if rawModelID == "" {
				return body, nil, nil
			}
			// URL-decode the modelId (Bedrock model IDs may be URL-encoded)
			decoded, err := url.PathUnescape(rawModelID)
			if err != nil {
				decoded = rawModelID
			}
			modelValue = decoded
		} else {
			return body, nil, nil
		}
	}

	modelStr, ok := modelValue.(string)
	if !ok || modelStr == "" {
		return body, nil, nil
	}

	var genaiRequestSuffix string
	if strings.Contains(req.Path, "/genai") {
		for _, sfx := range gemini.GeminiRequestSuffixPaths {
			if before, ok := strings.CutSuffix(modelStr, sfx); ok {
				modelStr = before
				genaiRequestSuffix = sfx
				break
			}
		}
	}

	// Parse provider and model from modelStr (format: "provider/model" or just "model")
	provider, model := schemas.ParseModelString(modelStr, "")

	// Extract normalized request type from context (set by HTTP middleware)
	requestType := ""
	if val := ctx.Value(schemas.BifrostContextKeyHTTPRequestType); val != nil {
		if requestTypeEnum, ok := val.(schemas.RequestType); ok {
			requestType = string(requestTypeEnum)
		} else if requestTypeStr, ok := val.(string); ok {
			requestType = requestTypeStr
		}
	}

	// Look up model cost-per-token rates for cost ceiling CEL variables
	inputCost, outputCost := comp.store.GetModelCostPerToken(provider, model)

	// Build routing context
	routingCtx := &RoutingContext{
		VirtualKey:               virtualKey,
		Provider:                 provider,
		Model:                    model,
		RequestType:              requestType,
		Headers:                  req.Headers,
		QueryParams:              req.Query,
		BudgetAndRateLimitStatus: comp.store.GetBudgetAndRateLimitStatus(ctx, model, provider, virtualKey, nil, nil, nil),
		InputTokenContextLength:  estimateInputContextLength(body),
		InputCostPerToken:        inputCost,
		OutputCostPerToken:       outputCost,
	}

	p.logger.Debug("[HTTPTransport] Built routing context: provider=%s, model=%s, requestType=%s, vk=%v, headerCount=%d, paramCount=%d",
		provider, model, requestType, virtualKey != nil, len(req.Headers), len(req.Query))

	// Evaluate routing rules
	decision, err := comp.engine.EvaluateRoutingRules(ctx, routingCtx)
	if err != nil {
		p.logger.Error("failed to evaluate routing rules: %v", err)
		ctx.AppendRoutingEngineLog(schemas.RoutingEngineRoutingRule, schemas.LogLevelError, fmt.Sprintf("Routing rule evaluation error: %v", err))
		return body, nil, nil
	}

	// If a routing rule matched, apply the decision
	if decision != nil {
		p.logger.Debug("[Governance] Routing rule matched: %s", decision.MatchedRuleName)
		schemas.AppendToContextList(ctx, schemas.BifrostContextKeyRoutingEnginesUsed, schemas.RoutingEngineRoutingRule)

		if decision.IsSemanticRouting() {
			// Semantic selection is applied by the caller after this returns.
			// Do not pin provider/model, write rule fallbacks, or pin a key.
			p.logger.Info("[Governance] 0/handoff: routing rule %q matched semantic_routing == true; handing off to semantic routing", decision.MatchedRuleName)
			return body, decision, nil
		}

		// Provider may be empty here: downstream routing stages can still add the prefix.
		writeModelBack(ctx, body, isGeminiPath, isBedrockPath, schemas.ModelProvider(decision.Provider), decision.Model, genaiRequestSuffix)

		// Add fallbacks if present; fill in the incoming model for fallbacks that omit it
		if len(decision.Fallbacks) > 0 {
			resolvedFallbacks := make([]string, 0, len(decision.Fallbacks))
			for _, fb := range decision.Fallbacks {
				fbProvider, fbModel := schemas.ParseModelString(fb, "")
				trimmedFbProvider := strings.TrimSpace(string(fbProvider))
				trimmedFbModel := strings.TrimSpace(fbModel)
				if trimmedFbProvider == "" {
					continue
				}
				if trimmedFbModel == "" && model != "" {
					resolvedFallbacks = append(resolvedFallbacks, trimmedFbProvider+"/"+model)
				} else {
					resolvedFallbacks = append(resolvedFallbacks, trimmedFbProvider+"/"+trimmedFbModel)
				}
			}
			body["fallbacks"] = resolvedFallbacks
		}

		// Pin specific API key by ID if the routing rule specifies one
		if decision.KeyID != "" {
			ctx.SetValue(schemas.BifrostContextKeyAPIKeyID, decision.KeyID)
		}

		p.logger.Info("[Governance] Applied routing decision: provider=%s, model=%s, keyID=%s, fallbacks=%v", decision.Provider, decision.Model, decision.KeyID, decision.Fallbacks)
	}

	return body, decision, nil
}

// addMCPIncludeTools adds the x-bf-mcp-include-tools header to the request headers
// Parameters:
//   - headers: The request headers
//   - virtualKey: The virtual key configuration
//
// Returns:
//   - map[string]string: The updated request headers
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) addMCPIncludeTools(headers map[string]string, virtualKey *configstoreTables.TableVirtualKey) (map[string]string, error) {
	if headers == nil {
		headers = make(map[string]string)
	}

	executeOnlyTools := make([]string, 0)

	// Build a lookup of AllowOnAllVirtualKeys clients: clientID -> clientName
	var allowAllVKsClients map[string]string
	if p.inMemoryStore != nil {
		allowAllVKsClients = p.inMemoryStore.GetMCPClientsAllowingAllVirtualKeys()
	}
	if allowAllVKsClients == nil {
		allowAllVKsClients = make(map[string]string)
	}

	// Process VK-specific MCP configs first — explicit config always overrides AllowOnAllVirtualKeys.
	// Track which AllowOnAllVirtualKeys clients have an explicit VK config so we don't double-add them.
	handledClients := make(map[string]bool)
	for _, vkMcpConfig := range virtualKey.MCPConfigs {
		clientID := vkMcpConfig.MCPClient.ClientID
		if _, isAllowAll := allowAllVKsClients[clientID]; isAllowAll {
			// Explicit VK config exists — it takes precedence; mark as handled regardless of tool list
			handledClients[clientID] = true
		}
		if vkMcpConfig.ToolsToExecute.IsEmpty() {
			// No tools specified in virtual key config - skip this client entirely
			continue
		}
		if vkMcpConfig.ToolsToExecute.IsUnrestricted() {
			executeOnlyTools = append(executeOnlyTools, fmt.Sprintf("%s-*", vkMcpConfig.MCPClient.Name))
			continue
		}
		for _, tool := range vkMcpConfig.ToolsToExecute {
			if tool != "" {
				executeOnlyTools = append(executeOnlyTools, fmt.Sprintf("%s-%s", vkMcpConfig.MCPClient.Name, tool))
			}
		}
	}

	// For AllowOnAllVirtualKeys clients with no explicit VK config, fall back to allowing all tools
	for clientID, clientName := range allowAllVKsClients {
		if !handledClients[clientID] {
			executeOnlyTools = append(executeOnlyTools, fmt.Sprintf("%s-*", clientName))
		}
	}

	// Set even when empty to exclude tools when no tools are present in the virtual key config
	headers["x-bf-mcp-include-tools"] = strings.Join(executeOnlyTools, ",")

	return headers, nil
}

// validateRequiredHeaders checks that all configured required headers are present in the request.
// Headers are compared case-insensitively (both sides lowercased).
// Returns a BifrostError with status 400 if any required headers are missing, or nil if all present.
func (p *GovernancePlugin) validateRequiredHeaders(ctx *schemas.BifrostContext) *schemas.BifrostError {
	if p.requiredHeaders == nil || len(*p.requiredHeaders) == 0 {
		return nil
	}
	headers, _ := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	if headers == nil {
		headers = map[string]string{}
	}
	var missing []string
	for _, h := range *p.requiredHeaders {
		if _, ok := headers[strings.ToLower(h)]; !ok {
			missing = append(missing, h)
		}
	}
	if len(missing) > 0 {
		return &schemas.BifrostError{
			Type:       bifrost.Ptr("missing_required_headers"),
			StatusCode: bifrost.Ptr(400),
			Error: &schemas.ErrorField{
				Message: fmt.Sprintf("missing required headers: %s", strings.Join(missing, ", ")),
			},
		}
	}
	return nil
}

// EvaluateGovernanceRequest is a common function that handles virtual key validation
// and governance evaluation logic. It returns the evaluation result and a BifrostError
// if the request should be rejected, or nil if allowed.
//
// Parameters:
//   - ctx: The Bifrost context
//   - evaluationRequest: The evaluation request with VirtualKey, Provider, Model, and RequestID
//
// Returns:
//   - *EvaluationResult: The governance evaluation result
//   - *schemas.BifrostError: The error to return if request is not allowed, nil if allowed
func (p *GovernancePlugin) EvaluateGovernanceRequest(ctx *schemas.BifrostContext, evaluationRequest *EvaluationRequest, requestType schemas.RequestType) (*EvaluationResult, *schemas.BifrostError) {
	// Select the right store + resolver for this request (tenant-aware in multi-tenant mode).
	store, resolver := p.getStoreAndResolverForContext(ctx)
	if store == nil || resolver == nil {
		// Unknown or unregistered tenant — skip governance rather than panic.
		return nil, nil
	}

	// Check if authentication is mandatory (either VK or user auth)
	// Checking if the virtual key is valid or not
	isVirtualKeyValid := false
	if evaluationRequest.VirtualKey != "" {
		_, exists := store.GetVirtualKey(ctx, evaluationRequest.VirtualKey)
		if exists {
			isVirtualKeyValid = true
		} else {
			// VK was provided but does not exist in the store — reject regardless of mandatory setting
			if p.logger != nil {
				p.logger.Warn("rejected virtual key: not found or revoked")
			}
			return nil, &schemas.BifrostError{
				Type:       bifrost.Ptr("virtual_key_not_found"),
				StatusCode: bifrost.Ptr(401),
				Error: &schemas.ErrorField{
					Message: InvalidAPIKeyMessage,
				},
			}
		}
	}
	p.cfgMutex.RLock()
	if !isVirtualKeyValid && evaluationRequest.UserID == "" && p.isVkMandatory != nil && *p.isVkMandatory {
		message := MissingAPIKeyMessage
		if p.isEnterprise {
			message = "authentication is required. Provide a tenant JWT with virtualKey claim or user token."
		}
		if p.logger != nil {
			p.logger.Warn("rejected request with no virtual key")
		}
		p.cfgMutex.RUnlock()
		return nil, &schemas.BifrostError{
			Type:       new("virtual_key_required"),
			StatusCode: new(401),
			Error: &schemas.ErrorField{
				Message: message,
			},
		}
	}
	p.cfgMutex.RUnlock()

	// Spend limits come exclusively from budgetusage__m (service / provider / user / account).
	// governance_budgets are never consulted for spend; governance_rate_limits still own
	// token and request throttling.

	// Read-only metadata calls (e.g. list models) set this flag to skip budget/rate-limit
	// checks while still enforcing VK identity (existence, active status, provider/model filtering).
	skipBudgetsAndRateLimits := bifrost.GetBoolFromContext(ctx, schemas.BifrostContextKeySkipBudgetAndRateLimits)

	// Provider/model rate limits.
	var result *EvaluationResult
	if !skipBudgetsAndRateLimits {
		result = resolver.EvaluateModelAndProviderRequest(ctx, evaluationRequest.Provider, evaluationRequest.Model)
	} else {
		result = &EvaluationResult{
			Decision: DecisionAllow,
			Reason:   "Skipping provider/model rate limit checks",
		}
	}

	// The flow for governance checks is:
	//   VK (identity + rate limits) -> org rate limits -> BudgetUsage spend limits
	// VK identity runs FIRST so that revoked, provider-disallowed, or model-disallowed
	// keys are blocked before any hierarchy state is consulted. Running the org or billing
	// scopes ahead of VK would leak topology: a revoked key attached to an over-budget
	// account would return 402 budget-exceeded instead of 403 VK-blocked, telling
	// an attacker the key's billing structure was validated.

	// Resolve the VK once; it feeds the VK evaluation, org rate limits, and billing scopes.
	var hierarchyVK *configstoreTables.TableVirtualKey
	if evaluationRequest.VirtualKey != "" {
		if vk, ok := store.GetVirtualKey(ctx, evaluationRequest.VirtualKey); ok && vk != nil {
			hierarchyVK = vk
		}
	}
	stampVirtualKeyOrgContext(ctx, hierarchyVK)

	// Step 1: Evaluate virtual key.
	// Identity + provider/model filtering always run when a VK is present; VK rate limits
	// are skipped for metadata calls and for the enterprise user-auth path.
	if result.Decision == DecisionAllow && evaluationRequest.VirtualKey != "" {
		skipVKRateLimits := skipBudgetsAndRateLimits
		if !skipVKRateLimits && evaluationRequest.UserID != "" {
			if tenantID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyTenantID); tenantID == "" {
				skipVKRateLimits = true
			}
		}
		result = resolver.EvaluateVirtualKeyRequest(ctx, evaluationRequest.VirtualKey, evaluationRequest.Provider, evaluationRequest.Model, requestType, skipVKRateLimits)
	}

	// Step 2: Org hierarchy rate limits.
	if !skipBudgetsAndRateLimits && result.Decision == DecisionAllow && hierarchyVK != nil {
		if scopeOrgID := hierarchyVK.GovernanceScopeOrgID(); scopeOrgID != nil {
			result = resolver.EvaluateOrgHierarchyRequest(ctx, *scopeOrgID, evaluationRequest)
		}
	}

	// Step 3: BudgetUsage spend limits (service / provider / user / org-unit / account hierarchy / prepaid wallet).
	if !skipBudgetsAndRateLimits && result.Decision == DecisionAllow {
		result = resolver.EvaluateBudgetUsageRequest(ctx, evaluationRequest, hierarchyVK)
	}

	// Check the actual MCP tools injected into the request against the VK MCPConfigs.
	// BifrostContextKeyMCPAddedTools is populated by AddToolsToRequest (which runs before
	// PreLLMHook), so it contains the real expanded tool names (e.g. "youtube-search") rather
	// than raw header patterns (e.g. "youtube-*"), giving us exact per-tool validation.
	if result.Decision == DecisionAllow && result.VirtualKey != nil {
		if addedTools, ok := ctx.Value(schemas.BifrostContextKeyMCPAddedTools).([]string); ok && len(addedTools) > 0 {
			// Fetch once before the loop to avoid repeated lock acquisitions per tool.
			var allowAllClients map[string]string
			if p.inMemoryStore != nil {
				allowAllClients = p.inMemoryStore.GetMCPClientsAllowingAllVirtualKeys()
			}
			var disallowed []string
			for _, tool := range addedTools {
				if !p.isMCPToolAllowedByVKWith(result.VirtualKey, tool, allowAllClients) {
					disallowed = append(disallowed, tool)
				}
			}
			if len(disallowed) > 0 {
				result = &EvaluationResult{
					Decision:   DecisionMCPToolBlocked,
					Reason:     fmt.Sprintf("MCP tools not allowed for virtual key '%s': %s", result.VirtualKey.Name, strings.Join(disallowed, ", ")),
					VirtualKey: result.VirtualKey,
				}
			}
		}
	}

	// Mark request as rejected in context if not allowed
	if result.Decision != DecisionAllow {
		if ctx != nil {
			if _, ok := ctx.Value(governanceRejectedContextKey).(bool); !ok {
				ctx.SetValue(governanceRejectedContextKey, true)
			}
			ctx.SetValue(schemas.BifrostContextKeyGovernanceDecision, string(result.Decision))
		}
		if p.logger != nil {
			p.logger.Warn("governance rejected request: decision=%s reason=%s", result.Decision, result.Reason)
		}
	}

	// Handle decision
	switch result.Decision {
	case DecisionAllow:
		// Clear any prior rejection flag (e.g. from a failed primary attempt
		// before a fallback retry). Without this, PostLLMHook would see the
		// stale flag and skip budget/rate-limit ID collection for the
		// successful fallback attempt.
		if ctx != nil {
			ctx.ClearValue(governanceRejectedContextKey)
		}
		return result, nil

	case DecisionVirtualKeyNotFound, DecisionVirtualKeyBlocked, DecisionModelBlocked, DecisionProviderBlocked:
		return result, &schemas.BifrostError{
			Type:       new(string(result.Decision)),
			StatusCode: new(403),
			Error: &schemas.ErrorField{
				Message: ClientMessage(result),
			},
		}

	case DecisionRateLimited, DecisionTokenLimited, DecisionRequestLimited:
		return result, &schemas.BifrostError{
			Type:       new(string(result.Decision)),
			StatusCode: new(429),
			Error: &schemas.ErrorField{
				Message: ClientMessage(result),
			},
		}

	case DecisionBudgetExceeded:
		return result, &schemas.BifrostError{
			Type:       new(string(result.Decision)),
			StatusCode: new(402),
			Error: &schemas.ErrorField{
				Message: ClientMessage(result),
			},
		}

	case DecisionMissingServiceID, DecisionAccountAmbiguous, DecisionWalletInsufficient, DecisionMissingAccount, DecisionMissingAccountExternalID:
		// Billing metadata is incomplete, so the request cannot be rated — reject it as a
		// bad request rather than letting unrated spend through.
		return result, &schemas.BifrostError{
			Type:       new(string(result.Decision)),
			StatusCode: new(400),
			Error: &schemas.ErrorField{
				Message: ClientMessage(result),
			},
		}

	case DecisionMCPToolBlocked:
		return result, &schemas.BifrostError{
			Type:       new(string(result.Decision)),
			StatusCode: new(403),
			Error: &schemas.ErrorField{
				Message: ClientMessage(result),
			},
		}

	default:
		// Fallback to deny for unknown decisions
		return result, &schemas.BifrostError{
			Type: new(string(result.Decision)),
			Error: &schemas.ErrorField{
				Message: "Governance decision error",
			},
		}
	}
}

// isMCPToolAllowedByVK checks whether a tool pattern (in "clientName-toolName" or "clientName-*"
// format) is permitted by the virtual key's MCPConfigs.
//
// Priority order:
//  1. If the VK has an explicit MCP config for this client, that config is authoritative (can allow or deny).
//  2. If no explicit config exists and the client has AllowOnAllVirtualKeys=true, all tools are allowed.
//
// For wildcard patterns ("clientName-*"): allowed if VK has the client configured with any tools.
// Specific tool enforcement happens at execution time via checkVKMCPToolAllowance.
// For specific tools ("clientName-toolName"): allowed if VK has "*" or the exact tool name.
func (p *GovernancePlugin) isMCPToolAllowedByVK(vk *configstoreTables.TableVirtualKey, toolPattern string) bool {
	var allowAllClients map[string]string
	if p.inMemoryStore != nil {
		allowAllClients = p.inMemoryStore.GetMCPClientsAllowingAllVirtualKeys()
	}
	return p.isMCPToolAllowedByVKWith(vk, toolPattern, allowAllClients)
}

// isMCPToolAllowedByVKWith checks whether a tool pattern is allowed by the virtual key,
// using a pre-fetched allowAllClients map (clientID → clientName) to avoid repeated lock
// acquisitions in loops.
func (p *GovernancePlugin) isMCPToolAllowedByVKWith(vk *configstoreTables.TableVirtualKey, toolPattern string, allowAllClients map[string]string) bool {
	// Check VK-specific MCP configs first — explicit config always overrides AllowOnAllVirtualKeys.
	for _, mcpConfig := range vk.MCPConfigs {
		clientName := mcpConfig.MCPClient.Name
		if toolPattern != clientName+"-*" && !strings.HasPrefix(toolPattern, clientName+"-") {
			continue
		}
		// Found an explicit config for this client — use it; do not fall back to AllowOnAllVirtualKeys.
		if toolPattern == clientName+"-*" {
			return !mcpConfig.ToolsToExecute.IsEmpty()
		}
		if mcpConfig.ToolsToExecute.IsUnrestricted() {
			return true
		}
		toolSuffix := strings.TrimPrefix(toolPattern, clientName+"-")
		return mcpConfig.ToolsToExecute.Contains(toolSuffix)
	}
	// No explicit VK config found — fall back to AllowOnAllVirtualKeys (allows all tools).
	for _, clientName := range allowAllClients {
		if strings.HasPrefix(toolPattern, clientName+"-") || toolPattern == clientName+"-*" {
			return true
		}
	}
	return false
}

// PreLLMHook intercepts requests before they are processed (governance decision point)
// Parameters:
//   - ctx: The Bifrost context
//   - req: The Bifrost request to be processed
//
// Returns:
//   - *schemas.BifrostRequest: The processed request
//   - *schemas.LLMPluginShortCircuit: The plugin short circuit if the request is not allowed
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	// If its skip key selection - in that case we need to skip virtual key selection too
	if bifrost.GetBoolFromContext(ctx, schemas.BifrostContextKeySkipKeySelection) {
		return req, nil, nil
	}
	// Validate required headers are present
	if headerErr := p.validateRequiredHeaders(ctx); headerErr != nil {
		return req, &schemas.LLMPluginShortCircuit{Error: headerErr}, nil
	}
	// Extract governance headers and virtual key using utility functions
	virtualKeyValue := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyVirtualKey)
	// Auth user (enterprise) vs body billing user_id — kept separate so body input cannot skip VK budgets.
	authUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyUserID)
	billingUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyBillingUserID)
	// Getting provider and mode from the request
	provider, model, _ := req.GetRequestFields()
	// Create request context for evaluation
	evaluationRequest := &EvaluationRequest{
		VirtualKey:    virtualKeyValue,
		Provider:      provider,
		Model:         model,
		UserID:        authUserID,
		BillingUserID: billingUserID,
	}
	// Evaluate governance using common function
	_, bifrostError := p.EvaluateGovernanceRequest(ctx, evaluationRequest, req.RequestType)
	// Convert BifrostError to LLMPluginShortCircuit if needed
	if bifrostError != nil {
		return req, &schemas.LLMPluginShortCircuit{
			Error: bifrostError,
		}, nil
	}

	comp := p.getComponentsForContext(ctx)
	if comp != nil && model != "" {
		stampRoutingSourceModelIDsContextIfUnset(ctx, comp.store, provider, model)
	}

	return req, nil, nil
}

// PostLLMHook processes the response and updates usage tracking (business logic execution)
// Parameters:
//   - ctx: The Bifrost context
//   - result: The Bifrost response to be processed
//   - err: The Bifrost error to be processed
//
// Returns:
//   - *schemas.BifrostResponse: The processed response
//   - *schemas.BifrostError: The processed error
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) PostLLMHook(ctx *schemas.BifrostContext, result *schemas.BifrostResponse, err *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return result, err, nil
	}
	if _, ok := ctx.Value(governanceRejectedContextKey).(bool); ok {
		return result, err, nil
	}

	// Extract request type, provider, and model
	requestType, provider, requestedModel, _ := bifrost.GetResponseFields(result, err)

	// Extract governance information
	virtualKey := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyVirtualKey)
	requestID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyRequestID)
	// Auth user for enterprise skip-VK behavior; billing body user_id only for attribution/budget bumps.
	authUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyUserID)
	billingUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyBillingUserID)
	userID := authUserID
	if userID == "" {
		userID = billingUserID
	}

	if requestType == schemas.ListModelsRequest && result != nil && result.ListModelsResponse != nil && virtualKey != "" {
		// filter models which are not supported on this virtual key
		result.ListModelsResponse.Data = p.filterModelsForVirtualKey(ctx, result.ListModelsResponse.Data, virtualKey)
	}

	isFinalChunk := bifrost.IsFinalChunk(ctx)

	// A data chunk commits the stream. CheckFirstStreamChunkForError only turns the
	// first chunk into a retry/fallback; later errors are terminal.
	if bifrost.IsStreamRequestType(requestType) && err == nil && result != nil {
		ctx.SetValue(streamDataChunkSeenContextKey, true)
	}

	// Always process usage tracking (with or without virtual key).
	// Enterprise user auth skips VK usage tracking so user-level governance owns limits.
	effectiveVK := virtualKey
	if authUserID != "" {
		if tenantID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyTenantID); tenantID == "" {
			effectiveVK = ""
		}
	}
	// If effectiveVK is empty, it will be passed as empty string to postHookWorker
	// The tracker will handle empty virtual keys gracefully by only updating provider-level and model-level usage
	if requestedModel != "" {
		// Collect the affected budget and rate-limit IDs synchronously (fast in-memory
		// lookups) and attach them to the context. The logging plugin reads these keys
		// when building the log entry, enabling ghost-node usage reconciliation to
		// attribute cost/tokens to the correct governance entities.
		budgetIDs, rateLimitIDs := comp.store.CollectApplicableGovernanceIDs(ctx, effectiveVK, provider, requestedModel)
		if len(budgetIDs) > 0 {
			ctx.SetValue(schemas.BifrostContextKeyGovernanceBudgetIDs, budgetIDs)
		}
		if len(rateLimitIDs) > 0 {
			ctx.SetValue(schemas.BifrostContextKeyGovernanceRateLimitIDs, rateLimitIDs)
		}

		// Captured here, before handleRequest advances the fallback index on this context.
		// A failed attempt that will be retried must not emit an InferenceUsage event.
		publishUsage := !failedAttemptWillBeRetried(ctx, err)

		// Non-final stream chunks only record time-to-first-token. Do it inline:
		// building a usage snapshot and a goroutine per chunk is pure overhead.
		if !isFinalChunk && bifrost.IsStreamRequestType(requestType) {
			if comp.tracker != nil {
				p.rememberStreamTTFT(requestID, responseLatencyMs(result))
			}
			return result, err, nil
		}
		// Copy every value the worker needs before returning. The goroutine runs
		// after fasthttp has released RequestCtx, so it must not read ctx or result.
		snap := snapshotInferenceUsage(ctx, result, provider, requestedModel, requestType, effectiveVK, requestID, userID, isFinalChunk, publishUsage)
		p.wg.Add(1)
		go func(snap inferenceUsageSnapshot) {
			defer p.wg.Done()
			p.postHookWorker(comp, snap)
		}(snap)
	}

	return result, err, nil
}

// PreMCPHook intercepts MCP tool execution requests before they are processed (governance decision point)
// Parameters:
//   - ctx: The Bifrost context
//   - req: The Bifrost MCP request to be processed
//
// Returns:
//   - *schemas.BifrostMCPRequest: The processed request
//   - *schemas.MCPPluginShortCircuit: The plugin short circuit if the request is not allowed
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) PreMCPHook(ctx *schemas.BifrostContext, req *schemas.BifrostMCPRequest) (*schemas.BifrostMCPRequest, *schemas.MCPPluginShortCircuit, error) {
	toolName := req.GetToolName()

	// Skip for non tool execution requests
	if !req.RequestType.IsExecuteTool() {
		return req, nil, nil
	}

	// Skip governance for codemode tools
	if bifrost.IsCodemodeTool(toolName) {
		return req, nil, nil
	}

	// Validate required headers are present
	if headerErr := p.validateRequiredHeaders(ctx); headerErr != nil {
		return req, &schemas.MCPPluginShortCircuit{Error: headerErr}, nil
	}

	// Extract governance headers and virtual key using utility functions
	virtualKeyValue := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyVirtualKey)
	// Auth user vs body billing user_id — kept separate so body input cannot skip VK budgets.
	authUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyUserID)
	billingUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyBillingUserID)

	// Create request context for evaluation (MCP requests don't have provider/model)
	evaluationRequest := &EvaluationRequest{
		VirtualKey:    virtualKeyValue,
		UserID:        authUserID,
		BillingUserID: billingUserID,
	}

	// Evaluate governance using common function
	_, bifrostError := p.EvaluateGovernanceRequest(ctx, evaluationRequest, schemas.MCPToolExecutionRequest)

	// Convert BifrostError to MCPPluginShortCircuit if needed
	if bifrostError != nil {
		return req, &schemas.MCPPluginShortCircuit{
			Error: bifrostError,
		}, nil
	}

	// Blind single-tool check: validate the specific tool being executed against VK MCPConfigs.
	// This runs independently of EvaluateGovernanceRequest to enforce execution-time allow-list.
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return req, &schemas.MCPPluginShortCircuit{Error: &schemas.BifrostError{
			Type:       bifrost.Ptr(string(DecisionVirtualKeyNotFound)),
			StatusCode: bifrost.Ptr(403),
			Error: &schemas.ErrorField{
				Message: "Tenant context required",
			},
		}}, nil
	}
	if virtualKeyValue != "" {
		vk, ok := comp.store.GetVirtualKey(ctx, virtualKeyValue)
		if !ok || vk == nil || !vk.IsActiveValue() {
			// VK became invalid after initial check - fail closed for security
			ctx.SetValue(governanceRejectedContextKey, true)
			return req, &schemas.MCPPluginShortCircuit{Error: &schemas.BifrostError{
				Type:       bifrost.Ptr(string(DecisionVirtualKeyNotFound)),
				StatusCode: bifrost.Ptr(403),
				Error: &schemas.ErrorField{
					Message: "Virtual key not found",
				},
			}}, nil
		}
		if !p.isMCPToolAllowedByVK(vk, toolName) {
			ctx.SetValue(governanceRejectedContextKey, true)
			return req, &schemas.MCPPluginShortCircuit{Error: &schemas.BifrostError{
				Type:       bifrost.Ptr(string(DecisionMCPToolBlocked)),
				StatusCode: bifrost.Ptr(403),
				Error: &schemas.ErrorField{
					Message: fmt.Sprintf("MCP tool '%s' is not allowed for virtual key '%s'", toolName, vk.Name),
				},
			}}, nil
		}
		return req, nil, nil
	}

	return req, nil, nil
}

// PostMCPHook processes the MCP response and updates usage tracking (business logic execution)
// Parameters:
//   - ctx: The Bifrost context
//   - resp: The Bifrost MCP response to be processed
//   - bifrostErr: The Bifrost error to be processed
//
// Returns:
//   - *schemas.BifrostMCPResponse: The processed response
//   - *schemas.BifrostError: The processed error
//   - error: Any error that occurred during processing
func (p *GovernancePlugin) PostMCPHook(ctx *schemas.BifrostContext, resp *schemas.BifrostMCPResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostMCPResponse, *schemas.BifrostError, error) {
	if _, ok := ctx.Value(governanceRejectedContextKey).(bool); ok {
		return resp, bifrostErr, nil
	}

	// Skip non tool-execute envelopes. The MCP gate stamps MCPRequestType on both
	// the success response (BifrostMCPResponse.ExtraFields) and the error
	// (BifrostError.ExtraFields), so a single check covers both paths.
	mcpReqType := schemas.MCPRequestType("")
	if resp != nil {
		mcpReqType = resp.ExtraFields.MCPRequestType
	} else if bifrostErr != nil {
		mcpReqType = bifrostErr.ExtraFields.MCPRequestType
	}
	if !mcpReqType.IsExecuteTool() {
		return resp, bifrostErr, nil
	}

	// Extract governance information
	virtualKey := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyVirtualKey)
	requestID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyRequestID)
	authUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyUserID)
	billingUserID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyBillingUserID)

	// When enterprise user auth is present, skip VK usage tracking to avoid double-counting.
	// Body billing user_id must not clear VK tracking.
	if authUserID != "" {
		virtualKey = ""
	}
	userID := authUserID
	if userID == "" {
		userID = billingUserID
	}

	// Skip if no virtual key
	if virtualKey == "" {
		return resp, bifrostErr, nil
	}

	// Determine if request was successful
	success := (resp != nil && bifrostErr == nil)

	// Skip usage tracking for codemode tools
	if success && resp != nil && bifrost.IsCodemodeTool(resp.ExtraFields.ToolName) {
		return resp, bifrostErr, nil
	}

	// Calculate MCP tool cost from catalog if available
	var toolCost float64
	if success && resp != nil && p.mcpCatalog != nil && resp.ExtraFields.ClientName != "" && resp.ExtraFields.ToolName != "" {
		// Use separate client name and tool name fields
		if pricingEntry, ok := p.mcpCatalog.GetPricingData(resp.ExtraFields.ClientName, resp.ExtraFields.ToolName); ok {
			toolCost = pricingEntry.CostPerExecution
			p.logger.Debug("MCP tool cost for %s.%s: $%.6f", resp.ExtraFields.ClientName, resp.ExtraFields.ToolName, toolCost)
		}
	}

	// Create usage update for tracker (business logic) - MCP requests track request count and tool cost.
	// Resolved here, on the request goroutine. The worker must not read ctx: fasthttp
	// reuses RequestCtx as soon as this hook returns.
	usageUpdate := &UsageUpdate{
		VirtualKey:   virtualKey,
		Success:      success,
		Cost:         toolCost,
		RequestID:    requestID,
		IsStreaming:  false,
		IsFinalChunk: true,
		HasUsageData: toolCost > 0, // Has usage data if we have a cost
	}
	comp := p.getComponentsForContext(ctx)
	if comp == nil || comp.tracker == nil {
		return resp, bifrostErr, nil
	}

	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		comp.tracker.UpdateUsage(context.Background(), usageUpdate)
	}()

	return resp, bifrostErr, nil
}

// Cleanup shuts down all components gracefully
func (p *GovernancePlugin) Cleanup() error {
	var cleanupErr error
	p.cleanupOnce.Do(func() {
		if p.tenantSyncCancel != nil {
			p.tenantSyncCancel()
		}
		if p.redisCache != nil {
			p.redisCache.stop()
		}
		if p.cancelFunc != nil {
			p.cancelFunc()
		}
		p.wg.Wait()
		p.tenantComponents.Range(func(_, value any) bool {
			comp, ok := value.(*tenantGovernanceComponents)
			if !ok || comp == nil || comp.tracker == nil {
				return true
			}
			if err := comp.tracker.Cleanup(); err != nil {
				cleanupErr = err
			}
			return true
		})
	})
	return cleanupErr
}

func extractBudgetTokenCounts(result *schemas.BifrostResponse) (promptTokens, completionTokens int) {
	if result == nil {
		return 0, 0
	}
	switch {
	case result.TextCompletionResponse != nil && result.TextCompletionResponse.Usage != nil:
		return result.TextCompletionResponse.Usage.PromptTokens, result.TextCompletionResponse.Usage.CompletionTokens
	case result.ChatResponse != nil && result.ChatResponse.Usage != nil:
		return result.ChatResponse.Usage.PromptTokens, result.ChatResponse.Usage.CompletionTokens
	case result.ResponsesResponse != nil && result.ResponsesResponse.Usage != nil:
		return result.ResponsesResponse.Usage.InputTokens, result.ResponsesResponse.Usage.OutputTokens
	case result.ResponsesStreamResponse != nil && result.ResponsesStreamResponse.Response != nil && result.ResponsesStreamResponse.Response.Usage != nil:
		return result.ResponsesStreamResponse.Response.Usage.InputTokens, result.ResponsesStreamResponse.Response.Usage.OutputTokens
	case result.EmbeddingResponse != nil && result.EmbeddingResponse.Usage != nil:
		return result.EmbeddingResponse.Usage.PromptTokens, 0
	default:
		return 0, 0
	}
}

// failedAttemptWillBeRetried reports whether this provider attempt failed and Bifrost will
// still try a configured fallback. It mirrors shouldTryFallbacks, using the fallback count
// stored on the context because PostLLMHook does not see the original request.
// Call it synchronously inside PostLLMHook: handleRequest advances the fallback index
// on the shared context as soon as this hook returns.
func failedAttemptWillBeRetried(ctx context.Context, err *schemas.BifrostError) bool {
	if err == nil {
		return false
	}
	// The stream was already handed to the client, so this error will not fall back.
	if bifrost.GetBoolFromContext(ctx, streamDataChunkSeenContextKey) {
		return false
	}
	if err.Error != nil && err.Error.Type != nil && *err.Error.Type == schemas.RequestCancelled {
		return false
	}
	if err.AllowFallbacks != nil && !*err.AllowFallbacks {
		return false
	}
	fallbackCount := bifrost.GetIntFromContext(ctx, schemas.BifrostContextKeyFallbackCount)
	if fallbackCount <= 0 {
		return false
	}
	fallbackIndex := bifrost.GetIntFromContext(ctx, schemas.BifrostContextKeyFallbackIndex)
	return fallbackIndex < fallbackCount
}

// postHookWorker updates rate-limit counters and publishes InferenceUsage.
// snap is a copy taken on the request goroutine. This function must not read
// the request context or the provider response.
func (p *GovernancePlugin) postHookWorker(comp *tenantGovernanceComponents, snap inferenceUsageSnapshot) {
	if comp == nil || comp.tracker == nil {
		return
	}
	isStreaming := bifrost.IsStreamRequestType(snap.RequestType)

	if isStreaming && !snap.IsFinalChunk {
		p.rememberStreamTTFT(snap.RequestID, snap.APILatencyMs)
		return
	}

	durationMs := snap.DurationMs
	if durationMs == 0 {
		durationMs = snap.APILatencyMs
	}

	// Streams report total duration on the final chunk, so fall back to the
	// first-chunk latency captured earlier; non-streaming TTFT is the duration.
	ttftMs := durationMs
	if isStreaming {
		if stored, ok := p.takeStreamTTFT(snap.RequestID); ok {
			ttftMs = stored
		}
	}

	// Spend is always rated by MPilot from the published InferenceUsage event.
	// Skip the event when this attempt failed and a fallback will still be tried;
	// the attempt that finishes (success, or the last failure) is the one that publishes.
	if snap.PublishUsage {
		p.publishInferenceUsage(comp, snap, durationMs, ttftMs)
	} else {
		p.logger.Debug("skipping InferenceUsage kafka publish: provider attempt failed and a fallback will be tried (request_id=%s)", snap.RequestID)
	}

	// Cost stays 0: the tracker only advances rate-limit counters, and BudgetUsage spend
	// arrives back from the database once MPilot Rating has priced the request.
	comp.tracker.UpdateUsage(context.Background(), &UsageUpdate{
		VirtualKey:   snap.VirtualKey,
		Provider:     snap.Provider,
		Model:        snap.Model,
		Success:      snap.Success,
		TokensUsed:   int64(snap.TotalTokens),
		Cost:         0,
		RequestID:    snap.RequestID,
		UserID:       snap.UserID,
		IsStreaming:  isStreaming,
		IsFinalChunk: snap.IsFinalChunk,
		HasUsageData: snap.TotalTokens > 0,
	})
}

// snapshotInferenceUsage copies the request and response fields the async worker
// needs. Call it before starting the goroutine.
func snapshotInferenceUsage(ctx context.Context, result *schemas.BifrostResponse, provider schemas.ModelProvider, model string, requestType schemas.RequestType, virtualKey, requestID, userID string, isFinalChunk, publishUsage bool) inferenceUsageSnapshot {
	promptTokens, completionTokens, totalTokens, cachedInputTokens, cacheCreationTokens, reasoningTokens, durationMs := usageCountersFromResponse(result)
	return inferenceUsageSnapshot{
		TenantID:            bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyTenantID),
		OrganizationID:      bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyGovernanceOrgID),
		VirtualKeyID:        bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyGovernanceVirtualKeyID),
		BillingUserID:       bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyBillingUserID),
		VirtualKey:          virtualKey,
		RequestID:           requestID,
		UserID:              userID,
		Provider:            provider,
		Model:               model,
		RequestType:         requestType,
		IsFinalChunk:        isFinalChunk,
		PublishUsage:        publishUsage,
		Success:             result != nil,
		PromptTokens:        promptTokens,
		CompletionTokens:    completionTokens,
		TotalTokens:         totalTokens,
		CachedInputTokens:   cachedInputTokens,
		CacheCreationTokens: cacheCreationTokens,
		ReasoningTokens:     reasoningTokens,
		DurationMs:          durationMs,
		APILatencyMs:        responseLatencyMs(result),
		BalanceUnchecked:    balanceUncheckedReason(ctx),
	}
}

func usageCountersFromResponse(result *schemas.BifrostResponse) (promptTokens, completionTokens, totalTokens, cachedInputTokens, cacheCreationTokens, reasoningTokens int, durationMs int64) {
	promptTokens, completionTokens = extractBudgetTokenCounts(result)
	if result == nil {
		return
	}
	switch {
	case result.TextCompletionResponse != nil && result.TextCompletionResponse.Usage != nil:
		totalTokens = result.TextCompletionResponse.Usage.TotalTokens
		if result.TextCompletionResponse.Usage.PromptTokensDetails != nil {
			cachedInputTokens = result.TextCompletionResponse.Usage.PromptTokensDetails.CachedReadTokens
			cacheCreationTokens = result.TextCompletionResponse.Usage.PromptTokensDetails.CachedWriteTokens
		}
		if result.TextCompletionResponse.Usage.CompletionTokensDetails != nil {
			reasoningTokens = result.TextCompletionResponse.Usage.CompletionTokensDetails.ReasoningTokens
		}
		durationMs = result.TextCompletionResponse.ExtraFields.Latency
	case result.ChatResponse != nil && result.ChatResponse.Usage != nil:
		totalTokens = result.ChatResponse.Usage.TotalTokens
		if result.ChatResponse.Usage.PromptTokensDetails != nil {
			cachedInputTokens = result.ChatResponse.Usage.PromptTokensDetails.CachedReadTokens
			cacheCreationTokens = result.ChatResponse.Usage.PromptTokensDetails.CachedWriteTokens
		}
		if result.ChatResponse.Usage.CompletionTokensDetails != nil {
			reasoningTokens = result.ChatResponse.Usage.CompletionTokensDetails.ReasoningTokens
		}
		durationMs = result.ChatResponse.ExtraFields.Latency
	case result.ResponsesResponse != nil && result.ResponsesResponse.Usage != nil:
		totalTokens = result.ResponsesResponse.Usage.TotalTokens
		if result.ResponsesResponse.Usage.InputTokensDetails != nil {
			cachedInputTokens = result.ResponsesResponse.Usage.InputTokensDetails.CachedReadTokens
			cacheCreationTokens = result.ResponsesResponse.Usage.InputTokensDetails.CachedWriteTokens
		}
		if result.ResponsesResponse.Usage.OutputTokensDetails != nil {
			reasoningTokens = result.ResponsesResponse.Usage.OutputTokensDetails.ReasoningTokens
		}
		durationMs = result.ResponsesResponse.ExtraFields.Latency
	case result.ResponsesStreamResponse != nil && result.ResponsesStreamResponse.Response != nil && result.ResponsesStreamResponse.Response.Usage != nil:
		totalTokens = result.ResponsesStreamResponse.Response.Usage.TotalTokens
		if result.ResponsesStreamResponse.Response.Usage.InputTokensDetails != nil {
			cachedInputTokens = result.ResponsesStreamResponse.Response.Usage.InputTokensDetails.CachedReadTokens
			cacheCreationTokens = result.ResponsesStreamResponse.Response.Usage.InputTokensDetails.CachedWriteTokens
		}
		if result.ResponsesStreamResponse.Response.Usage.OutputTokensDetails != nil {
			reasoningTokens = result.ResponsesStreamResponse.Response.Usage.OutputTokensDetails.ReasoningTokens
		}
		durationMs = result.ResponsesStreamResponse.ExtraFields.Latency
	case result.EmbeddingResponse != nil && result.EmbeddingResponse.Usage != nil:
		totalTokens = result.EmbeddingResponse.Usage.TotalTokens
		durationMs = result.EmbeddingResponse.ExtraFields.Latency
	case result.SpeechResponse != nil && result.SpeechResponse.Usage != nil:
		totalTokens = result.SpeechResponse.Usage.TotalTokens
		durationMs = result.SpeechResponse.ExtraFields.Latency
	case result.SpeechStreamResponse != nil && result.SpeechStreamResponse.Usage != nil:
		totalTokens = result.SpeechStreamResponse.Usage.TotalTokens
		durationMs = result.SpeechStreamResponse.ExtraFields.Latency
	case result.TranscriptionResponse != nil && result.TranscriptionResponse.Usage != nil && result.TranscriptionResponse.Usage.TotalTokens != nil:
		totalTokens = *result.TranscriptionResponse.Usage.TotalTokens
		durationMs = result.TranscriptionResponse.ExtraFields.Latency
	case result.TranscriptionStreamResponse != nil && result.TranscriptionStreamResponse.Usage != nil && result.TranscriptionStreamResponse.Usage.TotalTokens != nil:
		totalTokens = *result.TranscriptionStreamResponse.Usage.TotalTokens
		durationMs = result.TranscriptionStreamResponse.ExtraFields.Latency
	}
	return
}

// publishInferenceUsage builds the InferenceUsage Kafka payload and publishes via the injected publisher.
// It reads only the snapshot and the tenant store. The publish context is detached from the request.
func (p *GovernancePlugin) publishInferenceUsage(comp *tenantGovernanceComponents, snap inferenceUsageSnapshot, durationMs, ttftMs int64) {
	if p.usagePublisher == nil {
		return
	}
	if snap.TenantID == "" {
		p.logger.Debug("skipping InferenceUsage kafka publish: tenant id missing")
		return
	}

	serviceID := ""
	billingAccountRef := ""
	if comp != nil && comp.store != nil {
		serviceID = strings.TrimSpace(comp.store.ResolveConfigModelServiceID(snap.Provider, snap.Model))
	}
	if serviceID == "" {
		p.logger.Debug("skipping InferenceUsage kafka publish: service_id missing for model %s", snap.Model)
		return
	}

	if snap.OrganizationID == "" {
		p.logger.Debug("skipping InferenceUsage kafka publish: organizationId missing")
		return
	}

	// billingAccountRef is the leaf Account.external_id for the VK's organization.
	// Rating resolves the account by external id — no request-body account_id required.
	if comp != nil && comp.store != nil {
		billingAccountRef = strings.TrimSpace(comp.store.ResolveLeafAccountExternalID(snap.OrganizationID))
	}
	if billingAccountRef == "" {
		p.logger.Debug("skipping InferenceUsage kafka publish: leaf account external_id missing for org %s", snap.OrganizationID)
		return
	}

	virtualKeyID := snap.VirtualKeyID
	vkUserID := ""
	if snap.VirtualKey != "" && comp != nil && comp.store != nil {
		if vk, ok := comp.store.GetVirtualKey(context.Background(), snap.VirtualKey); ok && vk != nil {
			if virtualKeyID == "" {
				virtualKeyID = vk.ID
			}
			if vk.UserID != nil {
				vkUserID = strings.TrimSpace(*vk.UserID)
			}
		}
	}
	orgUnitID := ""
	if comp != nil && comp.store != nil {
		orgUnitID = strings.TrimSpace(comp.store.ResolveLeafOrgUnitID(vkUserID, snap.UserID, snap.BillingUserID))
	}

	externalTransactionID := snap.RequestID
	if externalTransactionID == "" {
		externalTransactionID = uuid.NewString()
	}
	eventTimestamp := time.Now().UTC()
	if durationMs > 0 {
		eventTimestamp = eventTimestamp.Add(-time.Duration(durationMs) * time.Millisecond)
	}

	// Keys must match the Service INPUT dimension names created by MPilot's
	// model inventory publish API.
	dimensions := map[string]string{
		"input_token":  strconv.Itoa(snap.PromptTokens),
		"output_token": strconv.Itoa(snap.CompletionTokens),
		"model":        snap.Model,
		"provider":     string(snap.Provider),
	}
	if snap.CachedInputTokens > 0 {
		dimensions["cached_input_token"] = strconv.Itoa(snap.CachedInputTokens)
	}
	if snap.CacheCreationTokens > 0 {
		dimensions["cache_creation_token"] = strconv.Itoa(snap.CacheCreationTokens)
	}
	if snap.ReasoningTokens > 0 {
		dimensions["reasoning_token"] = strconv.Itoa(snap.ReasoningTokens)
	}
	if ttftMs > 0 {
		dimensions["ttft_ms"] = strconv.FormatInt(ttftMs, 10)
	}
	if snap.APILatencyMs > 0 {
		dimensions["api_latency_ms"] = strconv.FormatInt(snap.APILatencyMs, 10)
	}
	if virtualKeyID != "" {
		dimensions["virtual_key_id"] = virtualKeyID
	}

	message := map[string]any{
		"externalTransactionId": externalTransactionID,
		"organizationId":        snap.OrganizationID,
		"serviceId":             serviceID,
		"eventTimestamp":        eventTimestamp.Format(time.RFC3339Nano),
		"billingAccountRef":     billingAccountRef,
		"dimensions":            dimensions,
	}
	if orgUnitID != "" {
		message["orgUnitId"] = orgUnitID
	}
	for _, candidate := range []string{vkUserID, snap.UserID, snap.BillingUserID} {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			message["userId"] = trimmed
			break
		}
	}
	if trimmedVirtualKey := strings.TrimSpace(snap.VirtualKey); trimmedVirtualKey != "" {
		message["virtualKeyId"] = trimmedVirtualKey
	}

	publishCtx, cancel := context.WithTimeout(context.Background(), inferenceUsagePublishTimeout)
	defer cancel()
	if err := p.usagePublisher.PublishUsage(publishCtx, snap.TenantID, billingAccountRef, message); err != nil {
		p.logger.Error("failed to publish InferenceUsage to kafka (request_id=%s): %v", snap.RequestID, err)
		p.recordBillingPipelineError(context.Background(), snap.TenantID, pipelineErrorTypePublishFailed, pipelineErrorStatusFailed, err.Error(), externalTransactionID, message)
	}
	if snap.BalanceUnchecked != "" {
		p.recordBillingPipelineError(context.Background(), snap.TenantID, pipelineErrorTypeBalanceUnchecked, pipelineErrorStatusUnchecked, snap.BalanceUnchecked, externalTransactionID, message)
	}
}

// rememberStreamTTFT records the latency of the first chunk seen for a request.
// Later chunks are ignored so the stored value stays the time to first token.
func (p *GovernancePlugin) rememberStreamTTFT(requestID string, latencyMs int64) {
	if requestID == "" || latencyMs <= 0 {
		return
	}
	p.streamTTFTMs.LoadOrStore(requestID, latencyMs)
}

// takeStreamTTFT returns and removes the stored first-chunk latency for a request.
func (p *GovernancePlugin) takeStreamTTFT(requestID string) (int64, bool) {
	if requestID == "" {
		return 0, false
	}
	value, ok := p.streamTTFTMs.LoadAndDelete(requestID)
	if !ok {
		return 0, false
	}
	latencyMs, ok := value.(int64)
	return latencyMs, ok
}

// responseLatencyMs reads the latency the provider reported for this response.
func responseLatencyMs(result *schemas.BifrostResponse) int64 {
	if result == nil {
		return 0
	}
	if extra := result.GetExtraFields(); extra != nil {
		return extra.Latency
	}
	return 0
}

// GetGovernanceStore returns the governance store for the tenant in ctx.
func (p *GovernancePlugin) GetGovernanceStore(ctx context.Context) GovernanceStore {
	comp := p.getComponentsForContext(ctx)
	if comp == nil {
		return nil
	}
	return comp.store
}

// uniqueNonEmptyStrings returns non-empty values in order, dropping duplicates.
func uniqueNonEmptyStrings(values ...string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if v == "" {
			continue
		}
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// GenerateVirtualKey is a helper function
func GenerateVirtualKey() string {
	return VirtualKeyPrefix + uuid.NewString()
}
