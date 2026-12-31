// Package server provides the HTTP server for Bifrost.
package server

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/fasthttp/router"
	"github.com/google/uuid"
	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/asyncjob"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/encrypt"
	dynamicPlugins "github.com/maximhq/bifrost/framework/plugins"
	"github.com/maximhq/bifrost/framework/temptoken"
	"github.com/maximhq/bifrost/framework/tracing"
	"github.com/maximhq/bifrost/plugins/billingreservation"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/plugins/logging"
	"github.com/maximhq/bifrost/plugins/prompts"
	"github.com/maximhq/bifrost/plugins/semanticcache"
	"github.com/maximhq/bifrost/plugins/telemetry"
	"github.com/maximhq/bifrost/transports/bifrost-http/handlers"
	"github.com/maximhq/bifrost/transports/bifrost-http/integrations"
	"github.com/maximhq/bifrost/transports/bifrost-http/lib"
	"github.com/maximhq/bifrost/transports/bifrost-http/lib/kafkainject"
	bfws "github.com/maximhq/bifrost/transports/bifrost-http/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

// Constants
const (
	DefaultHost           = "localhost"
	DefaultPort           = "8080"
	DefaultAppDir         = "" // Empty string means use OS-specific config directory
	DefaultLogLevel       = string(schemas.LogLevelInfo)
	DefaultLogOutputStyle = string(schemas.LoggerOutputTypeJSON)
)

var enterprisePlugins = []string{
	"datadog",
	"bigquery",
	"pubsub",
}

// pluginGovernanceStore resolves per-tenant governance state for async jobs.
type pluginGovernanceStore struct {
	plugin governance.BaseGovernancePlugin
}

func (p pluginGovernanceStore) GetVirtualKey(ctx context.Context, vkValue string) (*tables.TableVirtualKey, bool) {
	store := p.plugin.GetGovernanceStore(ctx)
	if store == nil {
		return nil, false
	}
	return store.GetVirtualKey(ctx, vkValue)
}

// ServerCallbacks is a interface that defines the callbacks for the server.
type ServerCallbacks interface {
	// Plugins callbacks
	ReloadPlugin(ctx context.Context, name string, path *string, pluginConfig any, placement *schemas.PluginPlacement, order *int) error
	RemovePlugin(ctx context.Context, name string) error
	GetPluginStatus(ctx context.Context) map[string]schemas.PluginStatus
	NormalizePluginConfig(name string, config map[string]any) (map[string]any, error)
	ExpandPluginConfigForAPI(name string, config map[string]any) (map[string]any, error)
	// Auth related callbacks
	UpdateAuthConfig(ctx context.Context, authConfig *configstore.AuthConfig) error
	ReloadClientConfigFromConfigStore(ctx context.Context) error
	// Pricing related callbacks
	UpdateSyncConfig(ctx context.Context) error
	ForceReloadPricing(ctx context.Context) error
	// Proxy related callbacks
	ReloadProxyConfig(ctx context.Context, config *tables.GlobalProxyConfig) error
	// Client config related callbacks
	ReloadHeaderFilterConfig(ctx context.Context, config *tables.GlobalHeaderFilterConfig) error
	UpdateDropExcessRequests(ctx context.Context, value bool)
	// Governance related callbacks
	GetGovernanceData(ctx context.Context) *governance.GovernanceData
	ReloadTeam(ctx context.Context, id string) (*tables.TableTeam, error)
	RemoveTeam(ctx context.Context, id string) error
	ReloadCustomer(ctx context.Context, id string) (*tables.TableCustomer, error)
	RemoveCustomer(ctx context.Context, id string) error
	// Virtual key related callbacks
	ReloadVirtualKey(ctx context.Context, id string) (*tables.TableVirtualKey, error)
	RemoveVirtualKey(ctx context.Context, id string) error
	// Provider related callbacks
	GetModelsForProvider(provider schemas.ModelProvider) []string
	GetUnfilteredModelsForProvider(provider schemas.ModelProvider) []string
	ReloadModelConfig(ctx context.Context, id string) (*tables.TableModelConfig, error)
	RemoveModelConfig(ctx context.Context, id string) error
	ReloadProvider(ctx context.Context, provider schemas.ModelProvider) (*tables.TableProvider, error)
	RemoveProvider(ctx context.Context, provider schemas.ModelProvider) error
	SyncProviderModelsForTenant(ctx context.Context, tenantID string) error
	ReloadRoutingRule(ctx context.Context, id string) error
	RemoveRoutingRule(ctx context.Context, id string) error
	// MCP related callbacks
	AddMCPClient(ctx context.Context, clientConfig *schemas.MCPClientConfig) error
	RemoveMCPClient(ctx context.Context, id string) error
	UpdateMCPClient(ctx context.Context, id string, updatedConfig *schemas.MCPClientConfig) error
	// UpdateMCPClientConnection reconnects an existing MCP client using updated headers
	UpdateMCPClientConnection(ctx context.Context, id string, newConfig *schemas.MCPClientConfig) error
	UpdateMCPToolManagerConfig(ctx context.Context, maxAgentDepth int, toolExecutionTimeoutInSeconds int, codeModeBindingLevel string, disableAutoToolInject bool) error
	// VerifyPerUserOAuthConnection verifies an MCP server using a temporary token and discovers tools.
	VerifyPerUserOAuthConnection(ctx context.Context, config *schemas.MCPClientConfig, accessToken string) (map[string]schemas.ChatTool, map[string]string, error)
	// SetClientTools updates the tool map for an existing client.
	SetClientTools(clientID string, tools map[string]schemas.ChatTool, toolNameMapping map[string]string)
	ReconnectMCPClient(ctx context.Context, id string) error
	DisableMCPClient(ctx context.Context, id string) error
	EnableMCPClient(ctx context.Context, id string) error
}

// BifrostHTTPServer represents a HTTP server instance.
type BifrostHTTPServer struct {
	Ctx    *schemas.BifrostContext
	cancel context.CancelFunc

	Version   string
	UIContent embed.FS

	Port   string
	Host   string
	AppDir string

	LogLevel        string
	LogOutputStyle  string
	AsyncJobCleaner *asyncjob.Cleaner

	Client *bifrost.Bifrost
	Config *lib.Config

	Server *fasthttp.Server
	Router *router.Router

	WebSocketHandler   *handlers.WebSocketHandler
	MCPServerHandler   *handlers.MCPServerHandler
	devPprofHandler    *handlers.DevPprofHandler
	IntegrationHandler *handlers.IntegrationHandler

	AuthMiddleware       *handlers.AuthMiddleware
	TracingMiddleware    *handlers.TracingMiddleware
	TenantMiddleware     *handlers.TenantMiddleware
	KafkaIngestHandler   *handlers.KafkaIngestHandler
	WSTicketStore        *handlers.WSTicketStore
	TempTokens           *temptoken.Service
	TempTokenSweepWorker *temptoken.SweepWorker

	wsPool *bfws.Pool
}

var logger schemas.Logger

// SetLogger sets the logger for the server.
func SetLogger(l schemas.Logger) {
	logger = l
}

// NewBifrostHTTPServer creates a new instance of BifrostHTTPServer.
func NewBifrostHTTPServer(version string, uiContent embed.FS) *BifrostHTTPServer {
	return &BifrostHTTPServer{
		Version:        version,
		UIContent:      uiContent,
		Port:           DefaultPort,
		Host:           DefaultHost,
		AppDir:         DefaultAppDir,
		LogLevel:       DefaultLogLevel,
		LogOutputStyle: DefaultLogOutputStyle,
	}
}

type GovernanceInMemoryStore struct {
	Config *lib.Config
}

func (s *GovernanceInMemoryStore) GetConfiguredProviders() map[schemas.ModelProvider]configstore.ProviderConfig {
	// Use read lock for thread-safe access - no need to copy on hot path
	s.Config.Mu.RLock()
	defer s.Config.Mu.RUnlock()
	return s.Config.Providers
}

func (s *GovernanceInMemoryStore) GetMCPClientsAllowingAllVirtualKeys() map[string]string {
	return s.Config.GetAllowOnAllVirtualKeysClients()
}

// AddMCPClient adds a new MCP client to the in-memory store
func (s *BifrostHTTPServer) AddMCPClient(ctx context.Context, clientConfig *schemas.MCPClientConfig) error {
	if err := s.Config.AddMCPClient(ctx, clientConfig); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after adding client: %v", err)
	}
	return nil
}

// ReconnectMCPClient reconnects an MCP client to the in-memory store
func (s *BifrostHTTPServer) ReconnectMCPClient(ctx context.Context, id string) error {
	// Check if client is registered in Bifrost (can be not registered if client initialization failed)
	if clients, err := s.Client.GetMCPClients(); err == nil && len(clients) > 0 {
		for _, client := range clients {
			if client.Config.ID == id {
				if err := s.Client.ReconnectMCPClient(id); err != nil {
					return err
				}
				return nil
			}
		}
	}
	// Config exists in store, but not in Bifrost (can happen if client initialization failed)
	clientConfig, err := s.Config.GetMCPClient(id)
	if err != nil {
		return err
	}
	if err := s.Client.AddMCPClient(clientConfig); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after adding client: %v", err)
	}
	return nil
}

// UpdateMCPClient updates an MCP client in the in-memory store
func (s *BifrostHTTPServer) UpdateMCPClient(ctx context.Context, id string, updatedConfig *schemas.MCPClientConfig) error {
	if err := s.Config.UpdateMCPClient(ctx, id, updatedConfig); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after editing client: %v", err)
	}
	return nil
}

// UpdateMCPClientConnection reconnects an existing MCP client using updated headers
func (s *BifrostHTTPServer) UpdateMCPClientConnection(ctx context.Context, id string, newConfig *schemas.MCPClientConfig) error {
	if err := s.Config.UpdateMCPClientConnection(ctx, id, newConfig); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after updating client connection: %v", err)
	}
	return nil
}

// RemoveMCPClient removes an MCP client from the in-memory store
func (s *BifrostHTTPServer) RemoveMCPClient(ctx context.Context, id string) error {
	if err := s.Config.RemoveMCPClient(ctx, id); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after removing client: %v", err)
	}
	return nil
}

// DisableMCPClient shuts down an MCP client's connection and workers without removing it.
func (s *BifrostHTTPServer) DisableMCPClient(ctx context.Context, id string) error {
	if err := s.Config.DisableMCPClient(ctx, id); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after disabling client: %v", err)
	}
	return nil
}

// EnableMCPClient reconnects a disabled MCP client and restarts its health monitor and tool syncer.
func (s *BifrostHTTPServer) EnableMCPClient(ctx context.Context, id string) error {
	if err := s.Config.EnableMCPClient(ctx, id); err != nil {
		return err
	}
	if err := s.MCPServerHandler.SyncAllMCPServers(ctx); err != nil {
		logger.Warn("failed to sync MCP servers after enabling client: %v", err)
	}
	return nil
}

// VerifyPerUserOAuthConnection delegates to the Bifrost client to verify an MCP
// server using a temporary access token and discover available tools.
func (s *BifrostHTTPServer) VerifyPerUserOAuthConnection(ctx context.Context, config *schemas.MCPClientConfig, accessToken string) (map[string]schemas.ChatTool, map[string]string, error) {
	return s.Client.VerifyPerUserOAuthConnection(ctx, config, accessToken)
}

// SetClientTools delegates to the Bifrost client to update tool map for an existing MCP client,
// then re-syncs the MCP server so the new tools are immediately visible via /mcp.
func (s *BifrostHTTPServer) SetClientTools(clientID string, tools map[string]schemas.ChatTool, toolNameMapping map[string]string) {
	s.Client.SetClientTools(clientID, tools, toolNameMapping)
	if err := s.MCPServerHandler.SyncAllMCPServers(context.Background()); err != nil {
		logger.Warn("failed to sync MCP servers after setting client tools: %v", err)
	}
}

// ExecuteChatMCPTool executes an MCP tool call and returns the result as a chat message.
func (s *BifrostHTTPServer) ExecuteChatMCPTool(ctx context.Context, toolCall *schemas.ChatAssistantMessageToolCall) (*schemas.ChatMessage, *schemas.BifrostError) {
	bifrostCtx := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	return s.Client.ExecuteChatMCPTool(bifrostCtx, toolCall)
}

// ExecuteResponsesMCPTool executes an MCP tool call and returns the result as a responses message.
func (s *BifrostHTTPServer) ExecuteResponsesMCPTool(ctx context.Context, toolCall *schemas.ResponsesToolMessage) (*schemas.ResponsesMessage, *schemas.BifrostError) {
	bifrostCtx := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	return s.Client.ExecuteResponsesMCPTool(bifrostCtx, toolCall)
}

func (s *BifrostHTTPServer) GetAvailableMCPTools(ctx context.Context) []schemas.ChatTool {
	bifrostCtx := schemas.NewBifrostContext(ctx, schemas.NoDeadline)
	return s.Client.GetAvailableMCPTools(bifrostCtx)
}

// markPluginDisabled marks a plugin as disabled in the plugin status
func (s *BifrostHTTPServer) markPluginDisabled(name string) error {
	return s.Config.UpdatePluginStatus(name, schemas.PluginStatusDisabled)
}

// getGovernancePluginName returns the governance plugin name from context or default
func (s *BifrostHTTPServer) getGovernancePluginName() string {
	if name, ok := s.Ctx.Value(schemas.BifrostContextKeyGovernancePluginName).(string); ok && name != "" {
		return name
	}
	return governance.PluginName
}

// getPromptsPluginName returns the prompts plugin name from context or default
func (s *BifrostHTTPServer) getPromptsPluginName() string {
	if name, ok := s.Ctx.Value(schemas.BifrostContextKeyPromptsPluginName).(string); ok && name != "" {
		return name
	}
	return prompts.PluginName
}

// getGovernancePlugin safely retrieves the governance plugin with proper locking.
// It acquires a read lock, finds the plugin, releases the lock, performs type assertion,
// and returns the BaseGovernancePlugin implementation or an error.
func (s *BifrostHTTPServer) getGovernancePlugin() (governance.BaseGovernancePlugin, error) {
	// Use type-safe finder from Config
	return lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, s.getGovernancePluginName())
}

// ReloadVirtualKey reloads a virtual key from the in-memory store
func (s *BifrostHTTPServer) ReloadVirtualKey(ctx context.Context, id string) (*tables.TableVirtualKey, error) {
	// Load relationships for response
	preloadedVk, err := s.Config.StoreFromContext(ctx).RetryOnNotFound(ctx, func(ctx context.Context) (any, error) {
		preloadedVk, err := s.Config.StoreFromContext(ctx).GetVirtualKey(ctx, id)
		if err != nil {
			return nil, err
		}
		return preloadedVk, nil
	}, lib.DBLookupMaxRetries, 2*lib.DBLookupDelay)
	if err != nil {
		logger.Error("failed to load virtual key: %v", err)
		return nil, err
	}
	if preloadedVk == nil {
		logger.Error("virtual key not found")
		return nil, fmt.Errorf("virtual key not found")
	}
	// Type assertion (should never happen)
	virtualKey, ok := preloadedVk.(*tables.TableVirtualKey)
	if !ok {
		logger.Error("virtual key type assertion failed")
		return nil, fmt.Errorf("virtual key type assertion failed")
	}
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return nil, err
	}
	if governanceData := governancePlugin.GetGovernanceStore(ctx).GetGovernanceData(ctx); governanceData != nil {
		for _, existingVK := range governanceData.VirtualKeys {
			if existingVK != nil && existingVK.ID == virtualKey.ID && existingVK.Value != "" && existingVK.Value != virtualKey.Value {
				s.MCPServerHandler.DeleteVKMCPServer(existingVK.Value)
				break
			}
		}
	}
	governancePlugin.GetGovernanceStore(ctx).UpdateVirtualKeyInMemory(ctx, virtualKey, nil, nil, nil)
	s.MCPServerHandler.SyncVKMCPServer(virtualKey)
	return virtualKey, nil
}

// RemoveVirtualKey removes a virtual key from the in-memory store
func (s *BifrostHTTPServer) RemoveVirtualKey(ctx context.Context, id string) error {
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return err
	}
	preloadedVk, err := s.Config.StoreFromContext(ctx).GetVirtualKey(ctx, id)
	if err != nil {
		if !errors.Is(err, configstore.ErrNotFound) {
			return err
		}
	}
	if preloadedVk == nil {
		// This could be broadcast message from other server, so we will just clean up in-memory store
		governancePlugin.GetGovernanceStore(ctx).DeleteVirtualKeyInMemory(ctx, id)
		return nil
	}
	governancePlugin.GetGovernanceStore(ctx).DeleteVirtualKeyInMemory(ctx, id)
	s.MCPServerHandler.DeleteVKMCPServer(preloadedVk.Value)
	return nil
}

// ReloadTeam loads a team from the database (teams are deprecated in the in-memory governance store).
func (s *BifrostHTTPServer) ReloadTeam(ctx context.Context, id string) (*tables.TableTeam, error) {
	preloadedTeam, err := s.Config.StoreFromContext(ctx).GetTeam(ctx, id)
	if err != nil {
		logger.Error("failed to load team: %v", err)
		return nil, err
	}
	return preloadedTeam, nil
}

// RemoveTeam is a no-op for the deprecated team in-memory cache.
func (s *BifrostHTTPServer) RemoveTeam(ctx context.Context, id string) error {
	_, err := s.Config.StoreFromContext(ctx).GetTeam(ctx, id)
	if err != nil && !errors.Is(err, configstore.ErrNotFound) {
		return err
	}
	return nil
}

// ReloadCustomer loads a customer from the database (customers are deprecated in the in-memory governance store).
func (s *BifrostHTTPServer) ReloadCustomer(ctx context.Context, id string) (*tables.TableCustomer, error) {
	preloadedCustomer, err := s.Config.StoreFromContext(ctx).GetCustomer(ctx, id)
	if err != nil {
		return nil, err
	}
	return preloadedCustomer, nil
}

// RemoveCustomer is a no-op for the deprecated customer in-memory cache.
func (s *BifrostHTTPServer) RemoveCustomer(ctx context.Context, id string) error {
	_, err := s.Config.StoreFromContext(ctx).GetCustomer(ctx, id)
	if err != nil && !errors.Is(err, configstore.ErrNotFound) {
		return err
	}
	return nil
}

// ReloadModelConfig reloads a model config from the database into in-memory store
// If usage was modified (e.g., reset due to config change), syncs it back to DB
func (s *BifrostHTTPServer) ReloadModelConfig(ctx context.Context, id string) (*tables.TableModelConfig, error) {
	preloadedMC, err := s.Config.StoreFromContext(ctx).GetModelConfigByID(ctx, id)
	if err != nil {
		logger.Error("failed to load model config: %v", err)
		return nil, err
	}
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return nil, err
	}
	// Update in memory and get back the potentially modified model config
	updatedMC := governancePlugin.GetGovernanceStore(ctx).UpdateModelConfigInMemory(ctx, preloadedMC)
	if updatedMC == nil {
		return preloadedMC, nil
	}

	preloadedBudgets := make(map[string]tables.TableBudget, len(preloadedMC.Budgets))
	for _, b := range preloadedMC.Budgets {
		preloadedBudgets[b.ID] = b
	}
	for _, updatedBudget := range updatedMC.Budgets {
		preloadedBudget, ok := preloadedBudgets[updatedBudget.ID]
		if !ok || updatedBudget.CurrentUsage == preloadedBudget.CurrentUsage {
			continue
		}
		if err := s.Config.StoreFromContext(ctx).UpdateBudgetUsage(ctx, updatedBudget.ID, updatedBudget.CurrentUsage); err != nil {
			logger.Error("failed to sync budget usage to database: %v", err)
		}
	}
	preloadedRateLimits := make(map[string]tables.TableRateLimit, len(preloadedMC.RateLimits))
	for _, rl := range preloadedMC.RateLimits {
		preloadedRateLimits[rl.ID] = rl
	}
	for _, updatedRL := range updatedMC.RateLimits {
		preloadedRL, ok := preloadedRateLimits[updatedRL.ID]
		if !ok {
			continue
		}
		tokenUsageChanged := updatedRL.TokenCurrentUsage != preloadedRL.TokenCurrentUsage
		requestUsageChanged := updatedRL.RequestCurrentUsage != preloadedRL.RequestCurrentUsage
		if !tokenUsageChanged && !requestUsageChanged {
			continue
		}
		if err := s.Config.StoreFromContext(ctx).UpdateRateLimitUsage(ctx, updatedRL.ID, updatedRL.TokenCurrentUsage, updatedRL.RequestCurrentUsage); err != nil {
			logger.Error("failed to sync rate limit usage to database: %v", err)
		}
	}

	return updatedMC, nil
}

// RemoveModelConfig removes a model config from the in-memory store
func (s *BifrostHTTPServer) RemoveModelConfig(ctx context.Context, id string) error {
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return err
	}
	governancePlugin.GetGovernanceStore(ctx).DeleteModelConfigInMemory(ctx, id)
	return nil
}

func (s *BifrostHTTPServer) ReloadProvider(ctx context.Context, provider schemas.ModelProvider) (*tables.TableProvider, error) {
	if s.Config == nil || s.Config.Registry() == nil {
		return nil, fmt.Errorf("tenant registry not found")
	}
	if s.Config.ModelCatalog == nil {
		return nil, fmt.Errorf("pricing manager not found")
	}
	if s.Client == nil {
		return nil, fmt.Errorf("bifrost client not found")
	}

	// Load provider from DB
	providerInfo, err := s.Config.StoreFromContext(ctx).GetProvider(ctx, provider)
	if err != nil {
		logger.Error("failed to load provider: %v", err)
		return nil, err
	}

	// Initialize updatedProvider
	updatedProvider := providerInfo

	// Sync model level budgets in governance plugin (if governance is enabled)
	if s.Config.IsPluginLoaded(s.getGovernancePluginName()) {
		governancePlugin, err := s.getGovernancePlugin()
		if err != nil {
			logger.Warn("governance plugin found but failed to get: %v", err)
		} else {
			// Update in memory and get back the potentially modified provider
			if govStore := governancePlugin.GetGovernanceStore(ctx); govStore != nil {
				govUpdated := govStore.UpdateProviderInMemory(ctx, providerInfo)
				if govUpdated != nil {
					updatedProvider = govUpdated
				}
			}

			preloadedBudgets := make(map[string]tables.TableBudget, len(providerInfo.Budgets))
			for _, b := range providerInfo.Budgets {
				preloadedBudgets[b.ID] = b
			}
			for _, updatedBudget := range updatedProvider.Budgets {
				preloadedBudget, ok := preloadedBudgets[updatedBudget.ID]
				if !ok || updatedBudget.CurrentUsage == preloadedBudget.CurrentUsage {
					continue
				}
				if err := s.Config.StoreFromContext(ctx).UpdateBudgetUsage(ctx, updatedBudget.ID, updatedBudget.CurrentUsage); err != nil {
					logger.Error("failed to sync budget usage to database: %v", err)
				}
			}
			preloadedRateLimits := make(map[string]tables.TableRateLimit, len(providerInfo.RateLimits))
			for _, rl := range providerInfo.RateLimits {
				preloadedRateLimits[rl.ID] = rl
			}
			for _, updatedRL := range updatedProvider.RateLimits {
				preloadedRL, ok := preloadedRateLimits[updatedRL.ID]
				if !ok {
					continue
				}
				tokenUsageChanged := updatedRL.TokenCurrentUsage != preloadedRL.TokenCurrentUsage
				requestUsageChanged := updatedRL.RequestCurrentUsage != preloadedRL.RequestCurrentUsage
				if !tokenUsageChanged && !requestUsageChanged {
					continue
				}
				if err := s.Config.StoreFromContext(ctx).UpdateRateLimitUsage(ctx, updatedRL.ID, updatedRL.TokenCurrentUsage, updatedRL.RequestCurrentUsage); err != nil {
					logger.Error("failed to sync rate limit usage to database: %v", err)
				}
			}
		}
	}

	// Read current key count from in-memory store (providerInfo.Keys is not preloaded from DB)
	inMemoryKeys, _ := s.Config.GetProviderKeysRaw(provider)
	isKeylessProvider := providerInfo.CustomProviderConfig != nil && providerInfo.CustomProviderConfig.IsKeyLess
	hasNoKeys := len(inMemoryKeys) == 0 && !isKeylessProvider

	// Getting allowed models from all provider keys (needed before model listing)
	providerKeys, err := s.Config.StoreFromContext(ctx).GetKeysByProviderID(ctx, providerInfo.ID)
	if err != nil {
		return nil, fmt.Errorf("failed to update provider model catalog: failed to get keys by provider: %s", err)
	}

	bfCtx := schemas.NewBifrostContext(ctx, time.Now().Add(15*time.Second))
	bfCtx.SetValue(schemas.BifrostContextKeySkipPluginPipeline, true)
	bfCtx.SetValue(schemas.BifrostContextKeyValidateKeys, true) // Validate keys during provider add/update
	defer bfCtx.Cancel()

	// Run filtered and unfiltered model listing concurrently
	var (
		allModels        *schemas.BifrostListModelsResponse
		bifrostErr       *schemas.BifrostError
		unfilteredModels *schemas.BifrostListModelsResponse
		listModelsErr    *schemas.BifrostError
		listWg           sync.WaitGroup
	)
	listWg.Add(2)
	go func() {
		defer listWg.Done()
		allModels, bifrostErr = s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
			Provider: provider,
		})
	}()
	go func() {
		defer listWg.Done()
		unfilteredModels, listModelsErr = s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
			Provider:   provider,
			Unfiltered: true,
		})
	}()
	listWg.Wait()

	if allModels != nil && len(allModels.KeyStatuses) > 0 && s.Config.StoreFromContext(ctx) != nil {
		s.updateKeyStatus(ctx, allModels.KeyStatuses)
	}
	if bifrostErr != nil {
		if len(bifrostErr.ExtraFields.KeyStatuses) > 0 && s.Config.StoreFromContext(ctx) != nil {
			s.updateKeyStatus(ctx, bifrostErr.ExtraFields.KeyStatuses)
		}

		if hasNoKeys {
			logger.Warn("model discovery skipped for provider %s: no keys configured", provider)
		} else {
			logger.Warn("failed to update provider model catalog: failed to list all models: %s. We are falling back onto the static datasheet", bifrost.GetErrorMessage(bifrostErr))
		}
		// In case of error, we return an empty list of models, and fallback onto the static datasheet
		allModels = &schemas.BifrostListModelsResponse{
			Data: make([]schemas.Model, 0),
		}
	}
	modelsInKeys := make([]schemas.Model, 0)
	for _, key := range providerKeys {
		if key.Models.IsUnrestricted() {
			continue
		}
		for _, model := range key.Models {
			modelsInKeys = append(modelsInKeys, schemas.Model{
				ID: string(provider) + "/" + model,
			})
		}
	}
	s.Config.ModelCatalog.UpsertModelDataForProvider(provider, allModels, modelsInKeys)
	if listModelsErr != nil {
		if hasNoKeys {
			logger.Warn("unfiltered model discovery skipped for provider %s: no keys configured", provider)
		} else {
			logger.Error("failed to list unfiltered models for provider %s: %v: falling back onto the static datasheet", provider, bifrost.GetErrorMessage(listModelsErr))
		}
	} else {
		s.Config.ModelCatalog.UpsertUnfilteredModelDataForProvider(provider, unfilteredModels)
	}
	s.syncListedModelsToConfigStore(ctx, provider, unfilteredModels, listModelsErr, allModels, bifrostErr)
	return updatedProvider, nil
}

func (s *BifrostHTTPServer) syncListedModelsToConfigStore(
	ctx context.Context,
	provider schemas.ModelProvider,
	unfiltered *schemas.BifrostListModelsResponse,
	unfilteredErr *schemas.BifrostError,
	filtered *schemas.BifrostListModelsResponse,
	filteredErr *schemas.BifrostError,
) {
	if s.Config == nil {
		return
	}
	store := s.Config.StoreFromContext(ctx)
	if store == nil {
		return
	}

	var listResp *schemas.BifrostListModelsResponse
	if unfilteredErr == nil && unfiltered != nil {
		listResp = unfiltered
	} else if filteredErr == nil && filtered != nil {
		listResp = filtered
	} else {
		return
	}

	modelNames := configstore.ModelNamesFromListResponse(provider, listResp)
	if len(modelNames) == 0 {
		return
	}
	tokenPricing := make(map[string]configstore.ConfigModelTokenPricing, len(modelNames))
	if s.Config.ModelCatalog != nil {
		for _, name := range modelNames {
			inputCost, outputCost := s.Config.ModelCatalog.GetChatTokenRates(string(provider), name)
			tokenPricing[name] = configstore.ConfigModelTokenPricing{
				InputCostPerToken:  inputCost,
				OutputCostPerToken: outputCost,
			}
		}
	}
	if err := store.SyncProviderModels(ctx, provider, modelNames, tokenPricing); err != nil {
		logger.Warn("failed to sync config_models for provider %s: %v", provider, err)
	}
}

// syncProviderModelsForTenant lists models for each provider in a single tenant and
// persists them into that tenant's config_models table.
func (s *BifrostHTTPServer) SyncProviderModelsForTenant(ctx context.Context, tenantID string) error {
	if tenantID == "" {
		return fmt.Errorf("tenant id is required")
	}
	if s.Config == nil || s.Config.TenantStore == nil || s.Config.TenantStore.Registry == nil {
		return fmt.Errorf("tenant store is not configured")
	}

	store := s.Config.TenantStore.Registry.GetStoreForTenant(ctx, tenantID)
	if store == nil {
		return fmt.Errorf("unknown tenant")
	}

	tenantCtx := context.WithValue(ctx, schemas.BifrostContextKeyTenantID, tenantID)
	providers, err := store.GetProvidersConfig(tenantCtx)
	if err != nil {
		return fmt.Errorf("failed to list providers for tenant %s: %w", tenantID, err)
	}

	for provider := range providers {
		if _, reloadErr := s.ReloadProvider(tenantCtx, provider); reloadErr != nil {
			return fmt.Errorf("provider model sync failed: %w", reloadErr)
		}
	}
	return nil
}

// syncProviderModelsForAllTenants lists models for each tenant's providers and
// persists them into that tenant's config_models table. Startup and pricing reload
// paths run without a tenant on the root context, so they must iterate tenants
// explicitly instead of relying on StoreFromContext(ctx).
func (s *BifrostHTTPServer) syncProviderModelsForAllTenants(ctx context.Context) {
	if s.Config == nil || s.Config.TenantStore == nil || s.Config.TenantStore.Registry == nil {
		return
	}

	registry := s.Config.TenantStore.Registry
	if err := registry.SyncTenants(ctx); err != nil {
		logger.Warn("tenant model sync: failed to refresh tenant registry: %v", err)
	}

	for _, tenantID := range registry.ListTenantIDs(ctx) {
		if err := s.SyncProviderModelsForTenant(ctx, tenantID); err != nil {
			logger.Warn("tenant model sync: failed for tenant %s: %v", tenantID, err)
		}
	}
}

// RemoveProvider removes a provider from the in-memory store
func (s *BifrostHTTPServer) RemoveProvider(ctx context.Context, provider schemas.ModelProvider) error {
	err := s.Client.RemoveProvider(provider)
	if err != nil && !strings.Contains(err.Error(), "not found") {
		logger.Error("failed to remove provider from client: %v", err)
		return err
	}
	err = s.Config.RemoveProvider(ctx, provider)
	if err != nil && !errors.Is(err, lib.ErrNotFound) {
		logger.Error("failed to remove provider from config: %v. Client and config may be out of sync, please restart bifrost", err)
		return fmt.Errorf("failed to remove provider from config: %w. Client and config may be out of sync, please restart bifrost", err)
	}
	governancePlugin, err := s.getGovernancePlugin()
	if err != nil {
		return err
	}
	governancePlugin.GetGovernanceStore(ctx).DeleteProviderInMemory(ctx, string(provider))
	if s.Config == nil || s.Config.ModelCatalog == nil {
		return fmt.Errorf("pricing manager not found")
	}
	s.Config.ModelCatalog.DeleteModelDataForProvider(provider)

	return nil
}

// GetGovernanceData returns the governance data
func (s *BifrostHTTPServer) GetGovernanceData(ctx context.Context) *governance.GovernanceData {
	// Use type-safe finder from Config
	governancePlugin, err := lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, s.getGovernancePluginName())
	if err != nil {
		return nil
	}
	return governancePlugin.GetGovernanceStore(ctx).GetGovernanceData(ctx)
}

// ReloadRoutingRule reloads a routing rule from the database into the governance store
func (s *BifrostHTTPServer) ReloadRoutingRule(ctx context.Context, id string) error {
	governancePluginName := governance.PluginName
	if name, ok := s.Ctx.Value(schemas.BifrostContextKeyGovernancePluginName).(string); ok && name != "" {
		governancePluginName = name
	}
	governancePlugin, err := lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, governancePluginName)
	if err != nil {
		return fmt.Errorf("governance plugin not found: %w", err)
	}
	// Get the governance store from the plugin
	store := governancePlugin.GetGovernanceStore(ctx)
	rule, err := s.Config.StoreFromContext(ctx).GetRoutingRule(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to get routing rule from config store: %w", err)
	}
	// Update the rule in the store (this updates the in-memory cache)
	if err := store.UpdateRoutingRuleInMemory(ctx, rule); err != nil {
		return fmt.Errorf("failed to update routing rule in store: %w", err)
	}
	return nil
}

// RemoveRoutingRule removes a routing rule from the governance store
func (s *BifrostHTTPServer) RemoveRoutingRule(ctx context.Context, id string) error {
	governancePluginName := governance.PluginName
	if name, ok := s.Ctx.Value(schemas.BifrostContextKeyGovernancePluginName).(string); ok && name != "" {
		governancePluginName = name
	}
	governancePlugin, err := lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, governancePluginName)
	if err != nil {
		return fmt.Errorf("governance plugin not found: %w", err)
	}
	// Get the governance store from the plugin
	store := governancePlugin.GetGovernanceStore(ctx)
	// Delete the rule from the store (this removes from in-memory cache)
	if err := store.DeleteRoutingRuleInMemory(ctx, id); err != nil {
		return fmt.Errorf("failed to delete routing rule from store: %w", err)
	}
	return nil
}

// ReloadClientConfigFromConfigStore reloads the client config from config store
func (s *BifrostHTTPServer) ReloadClientConfigFromConfigStore(ctx context.Context) error {
	if s.Config == nil || s.Config.Registry() == nil {
		return fmt.Errorf("tenant registry not found")
	}
	config, err := s.Config.StoreFromContext(ctx).GetClientConfig(context.Background())
	if err != nil {
		return fmt.Errorf("failed to get client config: %v", err)
	}
	if config == nil {
		return fmt.Errorf("client config not found")
	}
	*s.Config.ClientConfig = *config
	// Reloading whitelisted routes from the client config
	if s.AuthMiddleware != nil {
		s.AuthMiddleware.UpdateWhitelistedRoutes(config.WhitelistedRoutes)
		s.AuthMiddleware.UpdateTempTokenAuthEnabled(config.MCPEnableTempTokenAuth)
	}
	// Reloading config in bifrost client
	if s.Client != nil {
		account := lib.NewBaseAccount(s.Config)
		var mcpConfig *schemas.MCPConfig
		if s.Config.MCPConfig != nil {
			mcpConfig = s.Config.MCPConfig
		}
		s.Client.ReloadConfig(schemas.BifrostConfig{
			Account:            account,
			InitialPoolSize:    s.Config.ClientConfig.InitialPoolSize,
			DropExcessRequests: s.Config.ClientConfig.DropExcessRequests,
			LLMPlugins:         s.Config.GetLoadedLLMPlugins(),
			MCPPlugins:         s.Config.GetLoadedMCPPlugins(),
			MCPConfig:          mcpConfig,
			Logger:             logger,
		})
		if err := s.Client.UpdateToolManagerConfig(
			s.Config.ClientConfig.MCPAgentDepth,
			s.Config.ClientConfig.MCPToolExecutionTimeout,
			s.Config.ClientConfig.MCPCodeModeBindingLevel,
			s.Config.ClientConfig.MCPDisableAutoToolInject,
		); err != nil {
			logger.Warn("failed to sync MCP tool manager config during client config reload: %v", err)
		}
	}
	return nil
}

// UpdateAuthConfig updates auth config in the config store and updates the AuthMiddleware's in-memory config
func (s *BifrostHTTPServer) UpdateAuthConfig(ctx context.Context, authConfig *configstore.AuthConfig) error {
	if authConfig == nil {
		return fmt.Errorf("auth config is nil")
	}
	if s.Config == nil || s.Config.Registry() == nil {
		return fmt.Errorf("tenant registry not found")
	}
	// Allow disabling auth without credentials, but require them when enabling
	if authConfig.IsEnabled && (authConfig.AdminUserName == nil || authConfig.AdminUserName.GetValue() == "" || authConfig.AdminPassword == nil || authConfig.AdminPassword.GetValue() == "") {
		return fmt.Errorf("username and password are required when auth is enabled")
	}
	// Update the config store
	if err := s.Config.StoreFromContext(ctx).UpdateAuthConfig(ctx, authConfig); err != nil {
		return err
	}
	// Update the AuthMiddleware's in-memory config
	if s.AuthMiddleware != nil {
		// Fetch the updated config from the store to ensure we have the latest
		updatedAuthConfig, err := s.Config.StoreFromContext(ctx).GetAuthConfig(ctx)
		if err != nil {
			logger.Warn("failed to get auth config from store after update: %v", err)
			// Still update with what we have
			s.AuthMiddleware.UpdateAuthConfig(authConfig)
		} else {
			s.AuthMiddleware.UpdateAuthConfig(updatedAuthConfig)
		}
	}
	return nil
}

// UpdateDropExcessRequests updates excess requests config
func (s *BifrostHTTPServer) UpdateDropExcessRequests(ctx context.Context, value bool) {
	if s.Config == nil {
		return
	}
	s.Client.UpdateDropExcessRequests(value)
}

// UpdateMCPToolManagerConfig updates the MCP tool manager config.
// Always pass the current disableAutoToolInject value so it is never reset.
func (s *BifrostHTTPServer) UpdateMCPToolManagerConfig(ctx context.Context, maxAgentDepth int, toolExecutionTimeoutInSeconds int, codeModeBindingLevel string, disableAutoToolInject bool) error {
	if s.Config == nil {
		return fmt.Errorf("config not found")
	}
	return s.Client.UpdateToolManagerConfig(maxAgentDepth, toolExecutionTimeoutInSeconds, codeModeBindingLevel, disableAutoToolInject)
}

// reloadObservabilityPlugins reloads all observability plugins in the tracing middleware
func (s *BifrostHTTPServer) reloadObservabilityPlugins() {
	observabilityPlugins := s.CollectObservabilityPlugins()
	// Always update the tracing middleware, even with empty slice, to clear stale plugins
	s.TracingMiddleware.SetObservabilityPlugins(observabilityPlugins)
}

// ReloadPricingManager reloads the pricing manager
func (s *BifrostHTTPServer) UpdateSyncConfig(ctx context.Context) error {
	if s.Config == nil || s.Config.ModelCatalog == nil {
		return fmt.Errorf("pricing manager not found")
	}
	if s.Config.FrameworkConfig == nil || s.Config.FrameworkConfig.Pricing == nil {
		return fmt.Errorf("framework config not found")
	}
	return s.Config.ModelCatalog.UpdateSyncConfig(ctx, s.Config.FrameworkConfig.Pricing)
}

func (s *BifrostHTTPServer) populateModelPoolWithListModels(ctx context.Context) error {
	// Fetching keys for all providers and allowed models first
	// Based on allowed models we will set the data in the model catalog
	var wg sync.WaitGroup
	for provider, providerConfig := range s.Config.Providers {
		wg.Add(1)
		go func(provider schemas.ModelProvider, providerConfig configstore.ProviderConfig) {
			defer wg.Done()
			bfCtx := schemas.NewBifrostContext(ctx, time.Now().Add(15*time.Second))
			bfCtx.SetValue(schemas.BifrostContextKeySkipPluginPipeline, true)
			defer bfCtx.Cancel()
			modelData, filteredErr := s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
				Provider: provider,
			})
			if filteredErr != nil {
				logger.Error("failed to list models for provider %s: %v: falling back onto the static datasheet", provider, bifrost.GetErrorMessage(filteredErr))
			}
			allowedModels := make([]schemas.Model, 0)
			for _, key := range providerConfig.Keys {
				if key.Models.IsUnrestricted() {
					continue
				}
				for _, model := range key.Models {
					allowedModels = append(allowedModels, schemas.Model{
						ID: string(provider) + "/" + model,
					})
				}
			}
			s.Config.ModelCatalog.UpsertModelDataForProvider(provider, modelData, allowedModels)
			unfilteredModelData, unfilteredErr := s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
				Provider:   provider,
				Unfiltered: true,
			})
			if unfilteredErr != nil {
				logger.Error("failed to list unfiltered models for provider %s: %v: falling back onto the static datasheet", provider, bifrost.GetErrorMessage(unfilteredErr))
			} else {
				s.Config.ModelCatalog.UpsertUnfilteredModelDataForProvider(provider, unfilteredModelData)
			}
			s.syncListedModelsToConfigStore(ctx, provider, unfilteredModelData, unfilteredErr, modelData, filteredErr)
		}(provider, providerConfig)
	}
	wg.Wait()
	if s.Config.TenantStore != nil {
		s.syncProviderModelsForAllTenants(ctx)
	}
	return nil
}

// ForceReloadPricing triggers an immediate pricing sync and resets the sync timer
func (s *BifrostHTTPServer) ForceReloadPricing(ctx context.Context) error {
	if s.Config == nil {
		return fmt.Errorf("server config not initialized")
	}
	if s.Config.ModelCatalog != nil {
		if err := s.Config.ModelCatalog.ForceReloadPricing(ctx); err != nil {
			return fmt.Errorf("failed to force reload pricing: %w", err)
		}
		return s.populateModelPoolWithListModels(ctx)
	}
	return nil
}

// ReloadPricingFromDBAndPopulateModelPool reloads the pricing from DB and populates the model pool
func (s *BifrostHTTPServer) ReloadPricingFromDBAndPopulateModelPool(ctx context.Context) error {
	if s.Config == nil {
		return fmt.Errorf("server config not initialized")
	}
	if s.Config.ModelCatalog != nil {
		if err := s.Config.ModelCatalog.ReloadFromDB(ctx); err != nil {
			return fmt.Errorf("failed to reload pricing from DB: %w", err)
		}
		return s.populateModelPoolWithListModels(ctx)
	}
	return nil
}

// ReloadProxyConfig reloads the proxy configuration
func (s *BifrostHTTPServer) ReloadProxyConfig(ctx context.Context, config *tables.GlobalProxyConfig) error {
	if s.Config == nil {
		return fmt.Errorf("config not found")
	}
	// Store the proxy config in memory for use by components that need it
	s.Config.ProxyConfig = config
	logger.Info("proxy configuration reloaded: enabled=%t, type=%s", config.Enabled, config.Type)
	return nil
}

// ReloadHeaderFilterConfig reloads the header filter configuration
func (s *BifrostHTTPServer) ReloadHeaderFilterConfig(ctx context.Context, config *tables.GlobalHeaderFilterConfig) error {
	if s.Config == nil {
		return fmt.Errorf("config not found")
	}
	// Store the raw header filter config in ClientConfig
	s.Config.ClientConfig.HeaderFilterConfig = config
	// Compile into optimized matcher for O(1) per-request lookups
	s.Config.SetHeaderMatcher(lib.NewHeaderMatcher(config))
	allowlistLen := 0
	denylistLen := 0
	if config != nil {
		allowlistLen = len(config.Allowlist)
		denylistLen = len(config.Denylist)
	}
	logger.Info("header filter configuration reloaded: allowlist=%d, denylist=%d", allowlistLen, denylistLen)
	return nil
}

// GetModelsForProvider returns all models for a specific provider from the model catalog
func (s *BifrostHTTPServer) GetModelsForProvider(provider schemas.ModelProvider) []string {
	if s.Config == nil || s.Config.ModelCatalog == nil {
		return []string{}
	}
	return s.Config.ModelCatalog.GetModelsForProvider(provider)
}

// GetUnfilteredModelsForProvider returns all unfiltered models for a specific provider from the model catalog
func (s *BifrostHTTPServer) GetUnfilteredModelsForProvider(provider schemas.ModelProvider) []string {
	if s.Config == nil || s.Config.ModelCatalog == nil {
		return []string{}
	}
	return s.Config.ModelCatalog.GetUnfilteredModelsForProvider(provider)
}

// GetPluginStatus returns the status of all plugins
// Delegates to Config for centralized plugin status management
func (s *BifrostHTTPServer) GetPluginStatus(ctx context.Context) map[string]schemas.PluginStatus {
	return s.Config.GetPluginStatus()
}

// NormalizePluginConfig implements handlers.PluginsLoader. It looks up the plugin
// by name in the ConfigMarshallers cache and calls MarshalConfigForStorage if found.
// Returns nil, nil when the plugin is not loaded or does not implement ConfigMarshallerPlugin.
func (s *BifrostHTTPServer) NormalizePluginConfig(name string, config map[string]any) (map[string]any, error) {
	if m := s.Config.ConfigMarshallers.Load(); m != nil {
		if cm, ok := (*m)[name]; ok {
			return cm.MarshalConfigForStorage(config)
		}
	}
	return nil, nil
}

// ExpandPluginConfigForAPI implements handlers.PluginsLoader. It looks up the plugin
// by name in the ConfigMarshallers cache and calls RedactConfig if found.
// Returns nil, nil when the plugin is not loaded or does not implement ConfigMarshallerPlugin.
func (s *BifrostHTTPServer) ExpandPluginConfigForAPI(name string, config map[string]any) (map[string]any, error) {
	if m := s.Config.ConfigMarshallers.Load(); m != nil {
		if cm, ok := (*m)[name]; ok {
			return cm.RedactConfig(config)
		}
	}
	return nil, nil
}

// Helper to update error status
// Uses UpdatePluginOverallStatus to create the status entry if it doesn't exist,
// ensuring plugins that were never loaded can still have their error status tracked.
// Always returns the original error so the actual failure reason is surfaced to the user.
func (s *BifrostHTTPServer) updatePluginErrorStatus(name, step string, originalErr error) error {
	logs := []string{fmt.Sprintf("error %s plugin %s: %v", step, name, originalErr)}
	s.Config.UpdatePluginOverallStatus(name, name, schemas.PluginStatusError, logs, []schemas.PluginType{})
	return originalErr
}

// wireKafkaPublishers attaches the Kafka publishers to a plugin that publishes usage or balance updates.
// It does nothing for other plugins, or when Kafka is not set up (no tenant store, or still starting).
func (s *BifrostHTTPServer) wireKafkaPublishers(plugin schemas.BasePlugin) {
	if s.KafkaIngestHandler == nil {
		return
	}
	switch typedPlugin := plugin.(type) {
	case *governance.GovernancePlugin:
		typedPlugin.SetUsageEventPublisher(s.KafkaIngestHandler.UsagePublisher())
		logger.Info("governance InferenceUsage kafka publisher wired")
	case *billingreservation.Plugin:
		typedPlugin.SetBalanceEventPublisher(s.KafkaIngestHandler.UsagePublisher())
		logger.Info("billing reservation balance-update kafka publisher wired")
	}
}

// prepaidFundingResolver finds the wallet of a request with the governance plugin that is loaded at the
// time of the request, so reloading governance needs no new wiring. It is nil without that plugin.
func (s *BifrostHTTPServer) prepaidFundingResolver() billingreservation.FundingResolver {
	if _, err := lib.FindPluginAs[*governance.GovernancePlugin](s.Config, governance.PluginName); err != nil {
		return nil
	}
	return governanceFundingResolver{config: s.Config}
}

type governanceFundingResolver struct{ config *lib.Config }

var _ billingreservation.BudgetHoldResolver = governanceFundingResolver{}

func (r governanceFundingResolver) ResolvePrepaidFunding(ctx context.Context, orgID, provider, model string) (string, string, bool, error) {
	govPlugin, err := lib.FindPluginAs[*governance.GovernancePlugin](r.config, governance.PluginName)
	if err != nil {
		return "", "", false, err
	}
	return govPlugin.ResolvePrepaidFunding(ctx, orgID, provider, model)
}

func (r governanceFundingResolver) ResolveBudgetHolds(ctx context.Context) (string, map[string][]string) {
	govPlugin, err := lib.FindPluginAs[*governance.GovernancePlugin](r.config, governance.PluginName)
	if err != nil {
		return "", nil
	}
	return govPlugin.ResolveBudgetHolds(ctx)
}

func (r governanceFundingResolver) MarkBalanceUnchecked(ctx *schemas.BifrostContext, reason string) {
	if govPlugin, err := lib.FindPluginAs[*governance.GovernancePlugin](r.config, governance.PluginName); err == nil {
		govPlugin.MarkBalanceUnchecked(ctx, reason)
	}
}

// SyncLoadedPlugin syncs a loaded plugin to the Bifrost client and updates the plugin status
func (s *BifrostHTTPServer) SyncLoadedPlugin(ctx context.Context, name string, plugin schemas.BasePlugin, placement *schemas.PluginPlacement, order *int) error {
	if reservationPlugin, ok := plugin.(*billingreservation.Plugin); ok {
		reservationPlugin.SetFundingResolver(s.prepaidFundingResolver())
	}
	// Startup wires the publishers only once, so a new instance needs them before it takes requests.
	s.wireKafkaPublishers(plugin)
	// 2. Register (replaces old version atomically)
	if err := s.Config.ReloadPlugin(plugin); err != nil {
		return s.updatePluginErrorStatus(plugin.GetName(), "registering", err)
	}
	// 2b. Set order info and re-sort
	s.Config.SetPluginOrderInfo(plugin.GetName(), placement, order)
	s.Config.SortAndRebuildPlugins()
	// 3. Update Bifrost client
	if err := s.Client.ReloadPlugin(plugin, InferPluginTypes(plugin)); err != nil {
		return s.updatePluginErrorStatus(plugin.GetName(), "reloading bifrost config for", err)
	}
	// 3b. Sync plugin execution order from config to core
	s.Client.ReorderPlugins(s.Config.GetPluginOrder())
	// 4. Special handling for observability plugins
	if _, ok := plugin.(schemas.ObservabilityPlugin); ok {
		s.reloadObservabilityPlugins()
	}
	// 5. Update plugin status
	s.Config.UpdatePluginOverallStatus(plugin.GetName(), name, schemas.PluginStatusActive,
		[]string{fmt.Sprintf("plugin %s reloaded successfully", name)}, InferPluginTypes(plugin))
	return nil
}

// ReloadPlugin reloads a plugin with new instance and updates Bifrost core.
// The plugin is checked for LLM and MCP interfaces independently and registered
// to the appropriate arrays based on which interfaces it implements.
func (s *BifrostHTTPServer) ReloadPlugin(ctx context.Context, name string, path *string, pluginConfig any, placement *schemas.PluginPlacement, order *int) error {
	logger.Debug("reloading plugin %s", name)
	// 1. Instantiate new version
	plugin, err := InstantiatePlugin(ctx, name, path, pluginConfig, s.Config)
	if err != nil {
		return s.updatePluginErrorStatus(name, "loading", err)
	}
	// Wire the embedding executor on the new instance before syncing.
	if semanticCachePlugin, ok := plugin.(*semanticcache.Plugin); ok {
		semanticCachePlugin.SetEmbeddingRequestExecutor(s.Client.EmbeddingRequest)
	}
	return s.SyncLoadedPlugin(ctx, name, plugin, placement, order)
}

// RemovePlugin removes a plugin from the server.
// The plugin is removed from both LLM and MCP arrays independently if it exists in them.
func (s *BifrostHTTPServer) RemovePlugin(ctx context.Context, displayName string) error {
	// Get the actual plugin name from the display name
	name, ok := s.Config.GetPluginNameByDisplayName(displayName)
	if !ok {
		return dynamicPlugins.ErrPluginNotFound
	}

	// Check if plugin implements ObservabilityPlugin before removal
	var isObservability bool
	var err error
	var plugin schemas.BasePlugin
	if plugin, err = s.Config.FindPluginByName(name); err == nil {
		_, isObservability = plugin.(schemas.ObservabilityPlugin)
	}

	// 1. Unregister from config
	if err := s.Config.UnregisterPlugin(name); err != nil {
		return err
	}

	// 2. Update Bifrost client
	if err := s.Client.RemovePlugin(name, InferPluginTypes(plugin)); err != nil {
		logger.Warn("failed to reload bifrost config after plugin removal: %v", err)
	}

	// 3. Reload observability plugins if necessary
	if isObservability {
		s.reloadObservabilityPlugins()
	}

	// 4. Update status and marshaller
	if isDisabled, _ := ctx.Value(handlers.PluginDisabledKey).(bool); isDisabled {
		s.markPluginDisabled(name)
	} else {
		s.Config.DeletePluginOverallStatus(name)
		// Plugin is being permanently deleted: remove its config marshaller too.
		s.Config.RemoveConfigMarshaller(name)
	}

	return nil
}

// RegisterInferenceRoutes initializes the routes for the inference handler
func (s *BifrostHTTPServer) RegisterInferenceRoutes(ctx context.Context, middlewares ...schemas.BifrostHTTPMiddleware) error {
	// Initialize WebSocket pool and handler before integrations so it can be wired through
	s.wsPool = bfws.NewPool(s.Config.WebSocketConfig.Pool)
	wsResponsesHandler := handlers.NewWSResponsesHandler(s.Client, s.Config, s.wsPool)
	wsRealtimeHandler := handlers.NewWSRealtimeHandler(s.Client, s.Config, s.wsPool)
	webrtcRealtimeHandler := handlers.NewWebRTCRealtimeHandler(s.Client, s.Config)
	realtimeClientSecretsHandler := handlers.NewRealtimeClientSecretsHandler(s.Client, s.Config)

	inferenceHandler := handlers.NewInferenceHandler(s.Client, s.Config)
	s.IntegrationHandler = handlers.NewIntegrationHandler(s.Client, s.Config, wsResponsesHandler, wsRealtimeHandler, webrtcRealtimeHandler, realtimeClientSecretsHandler)
	mcpInferenceHandler := handlers.NewMCPInferenceHandler(s.Client, s.Config)
	mcpServerHandler, err := handlers.NewMCPServerHandler(ctx, s.Config, s)
	if err != nil {
		return fmt.Errorf("failed to initialize mcp server handler: %v", err)
	}
	s.MCPServerHandler = mcpServerHandler
	asyncHandler := handlers.NewAsyncHandler(s.Client, s.Config)
	s.IntegrationHandler.RegisterRoutes(s.Router, middlewares...)
	inferenceHandler.RegisterRoutes(s.Router, middlewares...)
	asyncHandler.RegisterRoutes(s.Router, middlewares...)
	mcpInferenceHandler.RegisterRoutes(s.Router, middlewares...)
	s.MCPServerHandler.RegisterRoutes(s.Router, middlewares...)
	return nil
}

// RegisterAPIRoutes initializes the routes for the Bifrost HTTP server.
func (s *BifrostHTTPServer) RegisterAPIRoutes(ctx context.Context, callbacks ServerCallbacks, middlewares ...schemas.BifrostHTTPMiddleware) error {
	var err error
	// Initializing plugin specific handlers
	var loggingHandler *handlers.LoggingHandler
	loggerPlugin, _ := lib.FindPluginAs[*logging.LoggerPlugin](s.Config, logging.PluginName)
	if loggerPlugin != nil {
		loggingHandler = handlers.NewLoggingHandler(loggerPlugin.GetPluginLogManager(), s, s.Config)
	}
	var governanceHandler *handlers.GovernanceHandler
	governancePluginName := governance.PluginName
	if name, ok := ctx.Value(schemas.BifrostContextKeyGovernancePluginName).(string); ok && name != "" {
		governancePluginName = name
	}
	governancePlugin, _ := lib.FindPluginAs[schemas.LLMPlugin](s.Config, governancePluginName)
	if governancePlugin != nil {
		governanceHandler, err = handlers.NewGovernanceHandler(callbacks, s.Config)
		if err != nil {
			return fmt.Errorf("failed to initialize governance handler: %v", err)
		}
	}
	// Resolve the semantic_cache plugin per request so plugin reloads via
	// /api/plugins are honored — the previous boot-time capture left stale
	// references and (worse) skipped route registration entirely when the
	// plugin wasn't in config.json at startup, causing 405 on all cache-clear
	// endpoints for the process lifetime.
	cacheHandler := handlers.NewCacheHandler(func() handlers.CacheClearer {
		p, err := lib.FindPluginAs[*semanticcache.Plugin](s.Config, semanticcache.PluginName)
		if err != nil || p == nil {
			return nil
		}
		return p
	})
	var promptsReloader handlers.PromptCacheReloader
	if promptsPlugin, err := lib.FindPluginAs[handlers.PromptCacheReloader](s.Config, s.getPromptsPluginName()); err == nil && promptsPlugin != nil {
		promptsReloader = promptsPlugin
	}
	// Websocket handler needs to go below UI handler
	logger.Debug("initializing websocket server")
	if s.WebSocketHandler == nil {
		s.WebSocketHandler = handlers.NewWebSocketHandler(s.Ctx, s.Config.ClientConfig.AllowedOrigins)
	}
	// Start WebSocket heartbeat
	s.WebSocketHandler.StartHeartbeat()
	// Adding telemetry middleware
	// Chaining all middlewares
	// lib.ChainMiddlewares chains multiple middlewares together
	healthHandler := handlers.NewHealthHandler(s.Config)
	providerHandler := handlers.NewProviderHandler(callbacks, s.Config, s.Client)
	oauthHandler := handlers.NewOAuthHandler(s.Config.OAuthProvider, s.Client, s.Config)
	mcpHandler := handlers.NewMCPHandler(callbacks, callbacks, s.Client, s.Config, oauthHandler)
	mcpSessionsHandler := handlers.NewMCPSessionsHandler(s.Config)
	configHandler := handlers.NewConfigHandler(callbacks, s.Config)
	pluginsHandler := handlers.NewPluginsHandler(callbacks, s.Config)
	sessionHandler := handlers.NewSessionHandler(s.Config, s.WSTicketStore)
	promptsHandler := handlers.NewPromptsHandler(s.Config, promptsReloader)
	featureFlagsHandler := handlers.NewFeatureFlagsHandler(s.Config.FeatureFlags, s.Config)
	// Going ahead with API handlers
	healthHandler.RegisterRoutes(s.Router, middlewares...)
	providerHandler.RegisterRoutes(s.Router, middlewares...)
	mcpHandler.RegisterRoutes(s.Router, middlewares...)
	mcpSessionsHandler.RegisterRoutes(s.Router, middlewares...)
	configHandler.RegisterRoutes(s.Router, middlewares...)
	oauthHandler.RegisterRoutes(s.Router, middlewares...)
	if pluginsHandler != nil {
		pluginsHandler.RegisterRoutes(s.Router, middlewares...)
	}
	if sessionHandler != nil {
		sessionHandler.RegisterRoutes(s.Router, middlewares...)
	}
	if promptsHandler != nil {
		promptsHandler.RegisterRoutes(s.Router, middlewares...)
	}
	cacheHandler.RegisterRoutes(s.Router, middlewares...)
	if featureFlagsHandler != nil {
		featureFlagsHandler.RegisterRoutes(s.Router, middlewares...)
	}
	if governanceHandler != nil {
		governanceHandler.RegisterRoutes(s.Router, middlewares...)
	}
	handlers.NewGuardrailHandler(s.Config).RegisterRoutes(s.Router, middlewares...)
	if loggingHandler != nil {
		loggingHandler.RegisterRoutes(s.Router, middlewares...)
	}
	if s.WebSocketHandler != nil {
		s.WebSocketHandler.RegisterRoutes(s.Router, middlewares...)
	}
	// Register dev pprof handler only in dev mode
	if handlers.IsDevMode() {
		logger.Info("dev mode enabled, registering pprof endpoints")
		s.devPprofHandler = handlers.NewDevPprofHandler()
		s.devPprofHandler.RegisterRoutes(s.Router, middlewares...)
	}
	metricsGatherer := prometheus.GathererFunc(func() ([]*dto.MetricFamily, error) {
		plugin, err := lib.FindPluginAs[*telemetry.PrometheusPlugin](s.Config, telemetry.PluginName)
		if err != nil || plugin == nil {
			return nil, nil
		}
		return plugin.GetMetricsGatherer().Gather()
	})
	metricsAdapter := fasthttpadaptor.NewFastHTTPHandler(promhttp.HandlerFor(metricsGatherer, promhttp.HandlerOpts{}))
	metricsHandler := func(ctx *fasthttp.RequestCtx) {
		plugin, err := lib.FindPluginAs[*telemetry.PrometheusPlugin](s.Config, telemetry.PluginName)
		if err != nil || plugin == nil || !plugin.IsMetricsEnabled() {
			handlers.SendError(ctx, fasthttp.StatusNotFound, "Route not found: "+string(ctx.Path()))
			return
		}
		metricsAdapter(ctx)
	}
	s.Router.GET("/metrics", lib.ChainMiddlewares(metricsHandler, middlewares...))
	// 404 handler
	s.Router.NotFound = func(ctx *fasthttp.RequestCtx) {
		handlers.SendError(ctx, fasthttp.StatusNotFound, "Route not found: "+string(ctx.Path()))
	}
	return nil
}

// RegisterUIRoutes registers the UI handler with the specified router
func (s *BifrostHTTPServer) RegisterUIRoutes(middlewares ...schemas.BifrostHTTPMiddleware) {
	// WARNING: This UI handler needs to be registered after all the other handlers
	handlers.NewUIHandler(s.UIContent).RegisterRoutes(s.Router, middlewares...)
}

// GetAllRedactedKeys gets all redacted keys from the config store
func (s *BifrostHTTPServer) GetAllRedactedKeys(ctx context.Context, ids []string) []schemas.Key {
	if s.Config == nil || s.Config.Registry() == nil {
		return nil
	}
	redactedKeys, err := s.Config.StoreFromContext(ctx).GetAllRedactedKeys(ctx, ids)
	if err != nil {
		logger.Error("failed to get all redacted keys: %v", err)
		return nil
	}
	return redactedKeys
}

// GetAllRedactedVirtualKeys gets all redacted virtual keys from the config store
func (s *BifrostHTTPServer) GetAllRedactedVirtualKeys(ctx context.Context, ids []string) []tables.TableVirtualKey {
	if s.Config == nil || s.Config.Registry() == nil {
		return nil
	}
	virtualKeys, err := s.Config.StoreFromContext(ctx).GetRedactedVirtualKeys(ctx, ids)
	if err != nil {
		logger.Error("failed to get all redacted virtual keys: %v", err)
		return nil
	}
	return virtualKeys
}

// GetAllRedactedRoutingRules gets all redacted routing rules from the config store
func (s *BifrostHTTPServer) GetAllRedactedRoutingRules(ctx context.Context, ids []string) []tables.TableRoutingRule {
	if s.Config == nil || s.Config.Registry() == nil {
		return nil
	}
	routingRules, err := s.Config.StoreFromContext(ctx).GetRedactedRoutingRules(ctx, ids)
	if err != nil {
		logger.Error("failed to get all redacted routing rules: %v", err)
		return nil
	}
	return routingRules
}

// PrepareCommonMiddlewares gets the common middlewares for the Bifrost HTTP server
func (s *BifrostHTTPServer) PrepareCommonMiddlewares() []schemas.BifrostHTTPMiddleware {
	commonMiddlewares := []schemas.BifrostHTTPMiddleware{}
	// Preparing middlewares
	// Initializing prometheus plugin
	prometheusPlugin, err := lib.FindPluginAs[*telemetry.PrometheusPlugin](s.Config, telemetry.PluginName)
	if err == nil {
		commonMiddlewares = append(commonMiddlewares, prometheusPlugin.HTTPMiddleware)
	} else {
		logger.Warn("prometheus plugin not found, skipping telemetry middleware")
	}
	return commonMiddlewares
}

// Bootstrap initializes the Bifrost HTTP server with all necessary components.
// It:
// 1. Initializes Prometheus collectors for monitoring
// 2. Reads and parses configuration from the specified config file
// 3. Initializes the Bifrost client with the configuration
// 4. Sets up HTTP routes for text and chat completions
//
// The server exposes the following endpoints:
//   - POST /v1/text/completions: For text completion requests
//   - POST /v1/chat/completions: For chat completion requests
//   - GET /metrics: For Prometheus metrics
func (s *BifrostHTTPServer) Bootstrap(ctx context.Context) error {
	var err error
	s.Ctx, s.cancel = schemas.NewBifrostContextWithCancel(ctx)
	handlers.SetVersion(s.Version)
	configDir := GetDefaultConfigDir(s.AppDir)

	// Ensure app directory exists
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		return fmt.Errorf("failed to create app directory %s: %v", configDir, err)
	}
	// Initialize high-performance configuration store with dedicated database
	s.Config, err = lib.LoadConfig(ctx, configDir)
	if err != nil {
		return fmt.Errorf("failed to load config %v", err)
	}
	// Multi-tenant: global DB + JWT middleware (governance wiring happens after plugins load).
	if s.Config.TenantStoreConfig != nil && s.Config.TenantStoreConfig.Enabled {
		tenantHolder, tenantErr := lib.InitTenantStore(ctx, s.Config.TenantStoreConfig, logger)
		if tenantErr != nil {
			return fmt.Errorf("failed to initialise tenant store: %v", tenantErr)
		}
		s.Config.TenantStore = tenantHolder
		if tenantHolder != nil {
			s.TenantMiddleware = handlers.NewTenantMiddleware(tenantHolder.JWTKey, tenantHolder.Registry, tenantHolder.AdminJWTKey)
		}
		if err := lib.InitTenantLogStores(ctx, s.Config.TenantStore, s.Config.LogsStoreConfig); err != nil {
			return fmt.Errorf("failed to initialise tenant log stores: %v", err)
		}
		if err := lib.InitTenantAsyncJobStores(ctx, s.Config.TenantStore); err != nil {
			return fmt.Errorf("failed to initialise tenant async job stores: %v", err)
		}
	}
	if s.Config.KVStore != nil {
		integrations.RegisterKVDecoders(s.Config.KVStore)
	}
	// Initialize WebSocket handler early so plugins can wire event broadcasters during Init.
	// Log callbacks are registered later in RegisterAPIRoutes when logging plugin is available.
	s.WebSocketHandler = handlers.NewWebSocketHandler(s.Ctx, s.Config.ClientConfig.AllowedOrigins)
	s.Config.EventBroadcaster = s.WebSocketHandler.BroadcastEvent
	// Initializing plugin loader
	s.Config.PluginLoader = &dynamicPlugins.SharedObjectPluginLoader{}
	// Async jobs use their own tenant store and are independent from audit logging.
	if s.Config.TenantStore != nil && s.Config.TenantStore.AsyncJobManager != nil {
		s.AsyncJobCleaner = asyncjob.NewCleaner(nil, s.Config.TenantStore.AsyncJobManager, logger)
		s.AsyncJobCleaner.StartCleanupRoutine()
	}
	// Load all plugins
	if err := s.LoadPlugins(ctx); err != nil {
		return fmt.Errorf("failed to instantiate plugins: %v", err)
	}
	// Redis replaces periodic governance configuration polling. The rate-limit
	// tracker keeps its independent persistence/reset cadence.
	if govPlugin, govErr := lib.FindPluginAs[*governance.GovernancePlugin](s.Config, governance.PluginName); govErr == nil {
		if s.TenantMiddleware != nil {
			s.TenantMiddleware.SetVirtualKeyResolver(govPlugin)
		}
		if s.Config.TenantStoreConfig != nil && s.Config.TenantStoreConfig.Enabled {
			if !govPlugin.HasRedisGovernanceCache() {
				return fmt.Errorf("tenant_store.governance_cache is required")
			}
			syncInterval := lib.TenantGovernanceSyncInterval(s.Config.TenantStoreConfig)
			govPlugin.StartRedisGovernanceCache(syncInterval)
			// Budget spend is written to Postgres by MPilot Rating; read it back
			// on the same cadence, independent of Redis version bumps.
			govPlugin.StartTenantSpendRefresh(syncInterval)
		}
		if s.Config.TenantStore != nil && s.Config.TenantStore.Manager != nil {
			// Governance caches per-tenant components holding a reference to the tenant
			// store; release them before the pool closes so usage is flushed and the next
			// request rebuilds against the reopened pool.
			s.Config.TenantStore.Manager.SetOnStoreClosing(func(_ context.Context, tenantID string, _ configstore.ConfigStore) {
				govPlugin.ReleaseTenant(tenantID)
			})
		}
		logger.Info("governance plugin configured for per-tenant store routing")
	}

	// Initialize async job executor independently from logstore.
	governancePlugin, govErr := lib.FindPluginAs[governance.BaseGovernancePlugin](s.Config, s.getGovernancePluginName())
	if govErr == nil {
		var resolver asyncjob.Resolver
		if s.Config.TenantStore != nil {
			resolver = s.Config.TenantStore.AsyncJobManager
		}
		s.Config.AsyncJobExecutor = asyncjob.NewExecutor(nil, resolver, pluginGovernanceStore{plugin: governancePlugin}, logger)
		logger.Info("async job executor initialized")
	}

	tableMCPConfig := s.Config.MCPConfig
	var mcpConfig *schemas.MCPConfig
	if tableMCPConfig != nil {
		mcpConfig = s.Config.MCPConfig
		if mcpConfig != nil {
			mcpConfig.FetchNewRequestIDFunc = func(ctx *schemas.BifrostContext) string {
				return uuid.New().String()
			}
		}
	}
	// Initialize bifrost client
	// Create account backed by the high-performance store (all processing is done in LoadFromDatabase)
	// The account interface now benefits from ultra-fast config access times via in-memory storage
	account := lib.NewBaseAccount(s.Config)
	s.Client, err = bifrost.Init(ctx, schemas.BifrostConfig{
		Account:            account,
		InitialPoolSize:    s.Config.ClientConfig.InitialPoolSize,
		DropExcessRequests: s.Config.ClientConfig.DropExcessRequests,
		LLMPlugins:         s.Config.GetLoadedLLMPlugins(),
		MCPPlugins:         s.Config.GetLoadedMCPPlugins(),
		MCPConfig:          mcpConfig,
		OAuth2Provider:     s.Config.OAuthProvider,
		Logger:             logger,
		KVStore:            s.Config.KVStore,
	})
	if err != nil {
		return fmt.Errorf("failed to initialize bifrost: %v", err)
	}
	logger.Info("bifrost client initialized")
	s.Config.SetBifrostClient(s.Client)
	// Hydrate provider configs from tenant databases before model discovery.
	if s.Config.TenantStore != nil {
		lib.SyncAllTenantProvidersOnce(ctx, s.Config, s.Client)
		lib.StartTenantProviderSync(ctx, s.Config, s.Client, lib.TenantGovernanceSyncInterval(s.Config.TenantStoreConfig))
	}
	// Sync plugin execution order from config to core (defensive — Init receives sorted list,
	// but this ensures order consistency if the loading path changes in the future)
	s.Client.ReorderPlugins(s.Config.GetPluginOrder())
	// List all models and add to model catalog with per-provider status tracking
	logger.Info("listing all models and adding to model catalog")
	if s.Config.ModelCatalog != nil {
		// Fetching keys for all providers and allowed models first
		// Based on allowed models we will set the data in the model catalog
		var wg sync.WaitGroup
		for provider, providerConfig := range s.Config.Providers {
			wg.Add(1)
			go func(provider schemas.ModelProvider, providerConfig configstore.ProviderConfig) {
				defer wg.Done()
				bfCtx := schemas.NewBifrostContext(ctx, time.Now().Add(15*time.Second))
				bfCtx.SetValue(schemas.BifrostContextKeySkipPluginPipeline, true)
				defer bfCtx.Cancel()

				modelData, filteredErr := s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
					Provider: provider,
				})
				if modelData != nil && len(modelData.KeyStatuses) > 0 && s.Config.StoreFromContext(ctx) != nil {
					s.updateKeyStatus(ctx, modelData.KeyStatuses)
				}
				if filteredErr != nil {
					if len(filteredErr.ExtraFields.KeyStatuses) > 0 && s.Config.StoreFromContext(ctx) != nil {
						s.updateKeyStatus(ctx, filteredErr.ExtraFields.KeyStatuses)
					}
					logger.Error("failed to list models for provider %s: %v: falling back onto the static datasheet", provider, bifrost.GetErrorMessage(filteredErr))
				}
				allowedModels := make([]schemas.Model, 0)
				for _, key := range providerConfig.Keys {
					if key.Models.IsUnrestricted() {
						continue
					}
					for _, model := range key.Models {
						allowedModels = append(allowedModels, schemas.Model{
							ID: string(provider) + "/" + model,
						})
					}
				}
				s.Config.ModelCatalog.UpsertModelDataForProvider(provider, modelData, allowedModels)
				unfilteredModelData, unfilteredErr := s.Client.ListModelsRequest(bfCtx, &schemas.BifrostListModelsRequest{
					Provider:   provider,
					Unfiltered: true,
				})
				if unfilteredErr != nil {
					logger.Error("failed to list unfiltered models for provider %s: %v: falling back onto the static datasheet", provider, bifrost.GetErrorMessage(unfilteredErr))
				} else {
					s.Config.ModelCatalog.UpsertUnfilteredModelDataForProvider(provider, unfilteredModelData)
				}
				if s.Config.TenantStore == nil {
					s.syncListedModelsToConfigStore(ctx, provider, unfilteredModelData, unfilteredErr, modelData, filteredErr)
				}
			}(provider, providerConfig)
		}
		wg.Wait()
		if s.Config.TenantStore != nil {
			s.syncProviderModelsForAllTenants(ctx)
		}
	}
	logger.Info("models added to catalog")
	// Initialize routes
	s.Router = router.New()
	commonMiddlewares := s.PrepareCommonMiddlewares()
	apiMiddlewares := commonMiddlewares
	inferenceMiddlewares := commonMiddlewares
	if s.Config.Registry() == nil {
		logger.Error("auth middleware requires tenant registry, skipping auth middleware initialization")
	} else {
		// Use a signed (stateless) ticket store when an encryption key is configured
		// so tickets are verifiable across nodes; otherwise fall back to in-memory.
		// NewSignedWSTicketStore handles empty key by degrading to in-memory mode.
		s.WSTicketStore = handlers.NewSignedWSTicketStore(encrypt.Key())
		// Initialize the temp-token service and register all scopes owned by the
		// handlers package. The service is the seam every "scoped, anonymous,
		// browser-only" workflow plugs into (currently just the MCP per-user OAuth
		// auth page
		s.TempTokens = temptoken.NewService(s.Config.Registry(), temptoken.NewRegistry())
		if regErr := handlers.RegisterTempTokenScopes(s.TempTokens); regErr != nil {
			s.WSTicketStore.Stop()
			s.WSTicketStore = nil
			return fmt.Errorf("failed to register temp token scopes: %v", regErr)
		}
		// Centralized janitor that reaps expired temp_tokens rows. Independent
		// of the per-user OAuth sweep so any future scope (not just mcp_auth)
		// benefits from the same cleanup loop without piggybacking on OAuth.
		s.TempTokenSweepWorker = temptoken.NewSweepWorker(s.TempTokens, logger)
		if s.TempTokenSweepWorker != nil {
			s.TempTokenSweepWorker.Start(s.Ctx)
		}
		// Hand the service to the OAuth provider so InitiateUserOAuthFlow mints
		// a mcp_auth token and embeds it as a URL fragment on the auth-page link.
		if s.Config.OAuthProvider != nil {
			s.Config.OAuthProvider.SetTempTokenService(s.TempTokens)
		}
		s.AuthMiddleware, err = handlers.InitAuthMiddleware(s.Config, s.WSTicketStore, s.TempTokens)
		if err != nil {
			s.WSTicketStore.Stop()
			s.WSTicketStore = nil
			if s.TempTokenSweepWorker != nil {
				s.TempTokenSweepWorker.Stop()
				s.TempTokenSweepWorker = nil
			}
			return fmt.Errorf("failed to initialize auth middleware: %v", err)
		}
		if ctx.Value(schemas.BifrostContextKeyIsEnterprise) == nil {
			apiMiddlewares = append(apiMiddlewares, s.AuthMiddleware.APIMiddleware())
		}
	}
	// Add semantic cache plugin embedding request executor if it exists
	semanticCachePlugin, err := lib.FindPluginAs[*semanticcache.Plugin](s.Config, semanticcache.PluginName)
	if err == nil && semanticCachePlugin != nil {
		semanticCachePlugin.SetEmbeddingRequestExecutor(s.Client.EmbeddingRequest)
	}
	// TenantMiddleware runs outermost so tenant ID is available to auth and handlers.
	// API routes use OptionalMiddleware to skip JWT on whitelisted paths.
	if s.TenantMiddleware != nil {
		apiMiddlewares = append([]schemas.BifrostHTTPMiddleware{s.TenantMiddleware.OptionalMiddleware()}, apiMiddlewares...)
	}
	// Register routes
	err = s.RegisterAPIRoutes(s.Ctx, s, apiMiddlewares...)
	if err != nil {
		if s.WSTicketStore != nil {
			s.WSTicketStore.Stop()
			s.WSTicketStore = nil
		}
		if s.TempTokenSweepWorker != nil {
			s.TempTokenSweepWorker.Stop()
			s.TempTokenSweepWorker = nil
		}
		return fmt.Errorf("failed to initialize routes: %v", err)
	}
	// Registering inference routes
	if ctx.Value(schemas.BifrostContextKeyIsEnterprise) == nil && s.AuthMiddleware != nil {
		inferenceMiddlewares = append(inferenceMiddlewares, s.AuthMiddleware.InferenceMiddleware())
	}
	// Once auth is done we will first add the Tracing middleware
	// Always add tracing middleware when tracer is enabled - it creates traces and sets traceID in context
	// The observability plugins are optional (can be empty if only logging is enabled)
	// Curating observability plugins
	observabilityPlugins := s.CollectObservabilityPlugins()
	// This enables the central streaming accumulator for both use cases
	// Initializing tracer with embedded streaming accumulator
	traceStore := tracing.NewTraceStore(60*time.Minute, logger)
	tracer := tracing.NewTracer(traceStore, s.Config.ModelCatalog, logger)
	tracer.SetObservabilityPlugins(observabilityPlugins)
	s.Client.SetTracer(tracer)
	s.TracingMiddleware = handlers.NewTracingMiddleware(tracer)
	// TransportInterceptor must be inside TracingMiddleware so that the tracing defer
	// runs AFTER transport post-hooks (capturing HTTPTransportPostHook plugin logs).
	// Order: Tracing.pre → TransportInterceptor.pre → handler → TransportInterceptor.post → Tracing.defer
	inferenceMiddlewares = append([]schemas.BifrostHTTPMiddleware{handlers.TransportInterceptorMiddleware(s.Config)}, inferenceMiddlewares...)
	inferenceMiddlewares = append([]schemas.BifrostHTTPMiddleware{s.TracingMiddleware.Middleware()}, inferenceMiddlewares...)
	if s.TenantMiddleware != nil {
		inferenceMiddlewares = append([]schemas.BifrostHTTPMiddleware{s.TenantMiddleware.Middleware()}, inferenceMiddlewares...)
	}

	err = s.RegisterInferenceRoutes(s.Ctx, inferenceMiddlewares...)
	if err != nil {
		if s.WSTicketStore != nil {
			s.WSTicketStore.Stop()
			s.WSTicketStore = nil
		}
		if s.TempTokenSweepWorker != nil {
			s.TempTokenSweepWorker.Stop()
			s.TempTokenSweepWorker = nil
		}
		return fmt.Errorf("failed to initialize inference routes: %v", err)
	}

	// High-throughput usage ingest: slim auth (tenant JWT, no VK) — no tracing/tenant VK middleware.
	// Standard usage publishing uses KAFKA_BOOTSTRAP_SERVERS and the same
	// KAFKA_USAGE_TOPIC_PREFIX configured in MPilot. Tenant mode refuses to start
	// without bootstrap servers so chat cannot run with a silent no-op publisher.
	if s.Config.TenantStore != nil {
		if _, err := kafkainject.StandardBootstrapServers(); err != nil {
			return fmt.Errorf("failed to initialize kafka usage publish: %w", err)
		}
		kafkaPool := kafkainject.NewPool(s.Config.Registry(), logger)
		kafkaSchemaCache := kafkainject.NewSchemaCache(s.Config.Registry())
		s.KafkaIngestHandler = handlers.NewKafkaIngestHandlerWithPool(s.Config.Registry(), kafkaPool, kafkaSchemaCache)
		if govPlugin, govErr := lib.FindPluginAs[*governance.GovernancePlugin](s.Config, governance.PluginName); govErr == nil {
			s.wireKafkaPublishers(govPlugin)
		}
		if reservationPlugin, reservationErr := lib.FindPluginAs[*billingreservation.Plugin](s.Config, billingreservation.PluginName); reservationErr == nil {
			reservationPlugin.SetFundingResolver(s.prepaidFundingResolver())
			s.wireKafkaPublishers(reservationPlugin)
		}
		if len(s.Config.TenantStore.AdminJWTKey) > 0 {
			ingestAuth := handlers.NewIngestAuthMiddleware(s.Config.TenantStore.AdminJWTKey)
			s.KafkaIngestHandler.RegisterRoutes(s.Router, ingestAuth.Middleware())
			logger.Info("registered usage ingest route POST /v1/ingest/usage (legacy POST /v1/ingest/kafka is deprecated)")
		} else {
			logger.Warn("kafka ingest HTTP route not registered: admin JWT key missing")
		}
	} else {
		logger.Warn("kafka ingest / usage publish not configured: tenant store missing")
	}

	// Register UI handler
	s.RegisterUIRoutes()
	// Create fasthttp server instance
	s.Server = &fasthttp.Server{
		Handler:            handlers.SecurityHeadersMiddleware()(handlers.CorsMiddleware(s.Config)(handlers.RequestDecompressionMiddleware(s.Config)(s.Router.Handler))),
		MaxRequestBodySize: s.Config.ClientConfig.MaxRequestBodySizeMB * 1024 * 1024,
		ReadBufferSize:     1024 * 64, // 64kb
		Concurrency:        256_000,
	}
	return nil
}

// Start starts the HTTP server at the specified host and port
// Also watches signals and errors
func (s *BifrostHTTPServer) Start() error {
	// Printing plugin status in a table
	for _, pluginStatus := range s.Config.GetPluginStatus() {
		logger.Info("plugin status: %s - %s", pluginStatus.Name, pluginStatus.Status)
	}
	// Create channels for signal and error handling
	sigChan := make(chan os.Signal, 1)
	errChan := make(chan error, 1)
	// Watching for signals
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	// Start server in a goroutine
	serverAddr := net.JoinHostPort(s.Host, s.Port)
	ln, err := net.Listen("tcp", serverAddr)
	if err != nil {
		return fmt.Errorf("failed to create listener on %s: %v", serverAddr, err)
	}
	go func() {
		logger.Info("successfully started bifrost, serving UI on http://%s:%s", s.Host, s.Port)
		if err := s.Server.Serve(ln); err != nil {
			errChan <- err
		}
	}()
	// Wait for either termination signal or server error
	select {
	case sig := <-sigChan:
		logger.Info("received signal %v, initiating graceful shutdown...", sig)
		if s.IntegrationHandler != nil {
			logger.Info("closing realtime transport sessions...")
			s.IntegrationHandler.Close()
		}
		// Create shutdown context with timeout
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		// Perform graceful shutdown
		if err := s.Server.Shutdown(); err != nil {
			logger.Error("error during graceful shutdown: %v", err)
		} else {
			logger.Info("server gracefully shutdown")
		}
		// Cancelling main context
		if s.cancel != nil {
			s.cancel()
		}
		// Wait for shutdown to complete or timeout
		done := make(chan struct{})
		go func() {
			defer close(done)
			logger.Info("shutting down bifrost client...")
			s.Client.Shutdown()
			logger.Info("bifrost client shutdown completed")
			logger.Info("cleaning up storage engines...")
			// Cleanup server-specific components
			if s.AsyncJobCleaner != nil {
				logger.Info("stopping async job cleaner...")
				s.AsyncJobCleaner.StopCleanupRoutine()
			}
			if s.WSTicketStore != nil {
				logger.Info("stopping ws ticket store...")
				s.WSTicketStore.Stop()
			}
			if s.TempTokenSweepWorker != nil {
				logger.Info("stopping temp-token sweep worker...")
				s.TempTokenSweepWorker.Stop()
			}
			if s.devPprofHandler != nil {
				logger.Info("stopping dev pprof handler...")
				s.devPprofHandler.Cleanup()
			}
			if s.wsPool != nil {
				logger.Info("closing websocket connection pool...")
				s.wsPool.Close()
			}
			// Cleanup Config and all its background components
			if s.Config != nil {
				s.Config.Close(shutdownCtx)
			}
			logger.Info("storage engines cleanup completed")
		}()
		select {
		case <-done:
			logger.Info("cleanup completed")
		case <-shutdownCtx.Done():
			logger.Warn("cleanup timed out after 30 seconds")
		}
		// Last, because requests publish their usage until the client has shut down.
		if s.KafkaIngestHandler != nil {
			logger.Info("sending buffered usage and closing kafka producers...")
			s.KafkaIngestHandler.Close()
		}

	case err := <-errChan:
		if s.IntegrationHandler != nil {
			s.IntegrationHandler.Close()
		}
		if s.KafkaIngestHandler != nil {
			s.KafkaIngestHandler.Close()
		}
		if s.wsPool != nil {
			s.wsPool.Close()
		}
		return err
	}
	return nil
}
