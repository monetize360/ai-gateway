package lib

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/asyncjob"
	"github.com/maximhq/bifrost/framework/configstore"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/framework/tenantstore"
)

// TenantStoreFileConfig is the config.json shape for multi-tenant mode.
type TenantStoreFileConfig struct {
	Enabled bool `json:"enabled"`
	// RefreshIntervalSeconds is retained only for backwards-compatible tenant lifecycle
	// maintenance. Governance configuration is synchronized by Redis pub/sub.
	RefreshIntervalSeconds int                            `json:"refresh_interval_seconds,omitempty"`
	GovernanceCache        *GovernanceCacheFileConfig     `json:"governance_cache,omitempty"`
	MaxIdleConns           int                            `json:"max_idle_conns,omitempty"`
	MaxOpenConns           int                            `json:"max_open_conns,omitempty"`
	ConnMaxLifetimeSeconds int                            `json:"conn_max_lifetime_seconds,omitempty"`
	ConnMaxIdleTimeSeconds int                            `json:"conn_max_idle_time_seconds,omitempty"`
	PoolIdleTimeoutSeconds int                            `json:"pool_idle_timeout_seconds,omitempty"`
	Global                 *TenantStoreGlobalPostgresFile `json:"global,omitempty"`
	JWTPublicKey           string                         `json:"jwt_public_key,omitempty"`
	JWTSecret              string                         `json:"jwt_secret,omitempty"`
	// AdminJWTPublicKey is the MPilot admin API RSA public key (jwt.key.public).
	// When set, tenant admin routes accept Bearer tokens that carry only tenantId.
	AdminJWTPublicKey string `json:"admin_jwt_public_key,omitempty"`
	// EncryptionPassword and EncryptionSalt are the MPilot encryption.password and encryption.salt
	// values (ENCRYPTION_PASSWORD / ENCRYPTION_SALT) that encrypt tenants.db_password. Use env.* references.
	// Required only when tenant db_password values are encrypted.
	EncryptionPassword string `json:"encryption_password,omitempty"`
	EncryptionSalt     string `json:"encryption_salt,omitempty"`
}

// GovernanceCacheFileConfig configures the shared L2 Redis cache used by the
// governance plugin. Sensitive values support the same environment expansion as
// other Bifrost configuration fields when they are converted by the plugin.
type GovernanceCacheFileConfig struct {
	Enabled       bool   `json:"enabled"`
	Address       string `json:"address"`
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	Database      int    `json:"database,omitempty"`
	TLS           bool   `json:"tls,omitempty"`
	KeyPrefix     string `json:"key_prefix,omitempty"`
	Channel       string `json:"channel,omitempty"`
	LRUCapacity   int    `json:"lru_capacity,omitempty"`
	LRUTTLSeconds int    `json:"lru_ttl_seconds,omitempty"`
	// BalanceKeyPrefix is MPilot's live balance namespace (default "mpilot:rcounter").
	BalanceKeyPrefix string `json:"balance_key_prefix,omitempty"`
	ConnectTimeoutMS int    `json:"connect_timeout_ms,omitempty"`
	// Cluster connects with a Redis Cluster client; address is then a comma separated seed node list.
	Cluster bool `json:"cluster,omitempty"`
	// TenantHashTag reads governance keys as "<prefix>:tenant:{<tenant>}:...". It must match MPilot's
	// app.ai-gateway.governance-cache.hash-tag-enabled. Defaults to true when omitted.
	TenantHashTag *bool `json:"tenant_hash_tag,omitempty"`
}

// TenantHashTagEnabled reports whether governance keys carry the tenant hash tag. It is true unless
// tenant_hash_tag is explicitly set to false.
func (c *GovernanceCacheFileConfig) TenantHashTagEnabled() bool {
	return c.TenantHashTag == nil || *c.TenantHashTag
}

// TenantStoreGlobalPostgresFile holds plain-string postgres settings for the global DB.
type TenantStoreGlobalPostgresFile struct {
	Host                   string `json:"host"`
	Port                   string `json:"port"`
	User                   string `json:"user"`
	Password               string `json:"password"`
	DBName                 string `json:"db_name"`
	SSLMode                string `json:"ssl_mode"`
	MaxIdleConns           int    `json:"max_idle_conns,omitempty"`
	MaxOpenConns           int    `json:"max_open_conns,omitempty"`
	ConnMaxLifetimeSeconds int    `json:"conn_max_lifetime_seconds,omitempty"`
	ConnMaxIdleTimeSeconds int    `json:"conn_max_idle_time_seconds,omitempty"`
}

// TenantStoreHolder wires the per-tenant ConfigStore registry and JWT verification
// key into the HTTP transport layer.
type TenantStoreHolder struct {
	Registry        tenantstore.Resolver
	Manager         *tenantstore.TenantDBManager
	LogStoreManager tenantstore.LogStoreResolver
	AsyncJobManager *tenantstore.TenantAsyncJobManager
	GlobalDB        *tenantstore.GlobalDB
	JWTKey          []byte
	AdminJWTKey     []byte
	PoolSettings    configstore.PostgresPoolSettings
}

// Close releases global DB and per-tenant connection pools.
func (h *TenantStoreHolder) Close(ctx context.Context) {
	if h == nil {
		return
	}
	if h.Manager != nil {
		h.Manager.Close(ctx)
	}
	if h.LogStoreManager != nil {
		h.LogStoreManager.Close(ctx)
	}
	if h.AsyncJobManager != nil {
		h.AsyncJobManager.Close(ctx)
	}
	if h.GlobalDB != nil {
		_ = h.GlobalDB.Close()
	}
}

// InitTenantStore bootstraps multi-tenant infrastructure. tenant_store.enabled must
// be true; there is no default filesystem config store.
func InitTenantStore(
	ctx context.Context,
	cfg *TenantStoreFileConfig,
	logger schemas.Logger,
) (*TenantStoreHolder, error) {
	if cfg == nil || !cfg.Enabled {
		return nil, fmt.Errorf("tenant_store.enabled must be true")
	}
	if cfg.Global == nil {
		return nil, fmt.Errorf("tenant_store.global is required when tenant_store.enabled is true")
	}

	jwtKeyMaterial := cfg.JWTPublicKey
	if jwtKeyMaterial == "" {
		jwtKeyMaterial = cfg.JWTSecret
	}
	jwtKey := tenantstore.FormatJWTVerificationKey(jwtKeyMaterial)
	if len(jwtKey) == 0 {
		return nil, fmt.Errorf("tenant_store.jwt_public_key or tenant_store.jwt_secret is required")
	}
	adminJWTKey := tenantstore.FormatJWTVerificationKey(cfg.AdminJWTPublicKey)

	globalCfg := postgresConfigFromFile(cfg.Global)
	if globalCfg != nil {
		if globalCfg.ConnMaxIdleTime <= 0 {
			globalCfg.ConnMaxIdleTime = durationFromPositiveSeconds(cfg.ConnMaxIdleTimeSeconds)
		}
		if globalCfg.ConnMaxLifetime <= 0 {
			globalCfg.ConnMaxLifetime = durationFromPositiveSeconds(cfg.ConnMaxLifetimeSeconds)
		}
	}
	passwordDecryptor, err := newTenantDBPasswordDecryptor(cfg.EncryptionPassword, cfg.EncryptionSalt)
	if err != nil {
		return nil, fmt.Errorf("invalid tenant_store encryption settings: %w", err)
	}
	globalDB, err := tenantstore.NewGlobalDB(ctx, globalCfg, passwordDecryptor, logger)
	if err != nil {
		return nil, fmt.Errorf("failed to initialise global tenant DB: %w", err)
	}

	manager := tenantstore.NewTenantDBManager(globalDB, tenantPoolSettingsFromFile(cfg), logger)

	registry := tenantstore.NewTenantConfigRegistry(manager)

	holder := &TenantStoreHolder{
		Registry:     registry,
		Manager:      manager,
		GlobalDB:     globalDB,
		JWTKey:       jwtKey,
		AdminJWTKey:  adminJWTKey,
		PoolSettings: tenantPoolSettingsFromFile(cfg),
	}

	logger.Info("multi-tenant mode enabled")
	return holder, nil
}

func newTenantDBPasswordDecryptor(rawPassword, rawSalt string) (*tenantstore.DBPasswordDecryptor, error) {
	rawPassword = strings.TrimSpace(rawPassword)
	rawSalt = strings.TrimSpace(rawSalt)
	if rawPassword == "" && rawSalt == "" {
		return tenantstore.NewDBPasswordDecryptor("", "")
	}
	if rawPassword == "" || rawSalt == "" {
		return nil, fmt.Errorf("encryption_password and encryption_salt must both be set")
	}

	resolvedPassword, err := resolveRequiredTenantSecret("encryption_password", rawPassword)
	if err != nil {
		return nil, err
	}
	resolvedSalt, err := resolveRequiredTenantSecret("encryption_salt", rawSalt)
	if err != nil {
		return nil, err
	}
	return tenantstore.NewDBPasswordDecryptor(resolvedPassword, resolvedSalt)
}

func resolveRequiredTenantSecret(fieldName, rawValue string) (string, error) {
	envVar := schemas.NewEnvVar(rawValue)
	value := envVar.GetValue()
	if value != "" {
		return value, nil
	}
	if envVar.FromEnv {
		return "", fmt.Errorf("%s references %s, which is unset or empty", fieldName, envVar.EnvVar)
	}
	return "", fmt.Errorf("%s resolved to an empty value", fieldName)
}

func postgresConfigFromFile(cfg *TenantStoreGlobalPostgresFile) *tenantstore.PostgresConfig {
	if cfg == nil {
		return nil
	}
	sslMode := cfg.SSLMode
	if sslMode == "" {
		sslMode = "disable"
	}
	port := cfg.Port
	if port == "" {
		port = "5432"
	}
	return &tenantstore.PostgresConfig{
		Host:            schemas.NewEnvVar(cfg.Host),
		Port:            schemas.NewEnvVar(port),
		User:            schemas.NewEnvVar(cfg.User),
		Password:        schemas.NewEnvVar(cfg.Password),
		DBName:          schemas.NewEnvVar(cfg.DBName),
		SSLMode:         schemas.NewEnvVar(sslMode),
		MaxIdleConns:    cfg.MaxIdleConns,
		MaxOpenConns:    cfg.MaxOpenConns,
		ConnMaxIdleTime: durationFromPositiveSeconds(cfg.ConnMaxIdleTimeSeconds),
		ConnMaxLifetime: durationFromPositiveSeconds(cfg.ConnMaxLifetimeSeconds),
	}
}

// LogStorePostgresConfigFromTenantStore builds a logs_store Postgres config from
// tenant_store.global (and top-level tenant_store pool defaults when global omits them).
func LogStorePostgresConfigFromTenantStore(cfg *TenantStoreFileConfig) (*logstore.PostgresConfig, error) {
	if cfg == nil || cfg.Global == nil {
		return nil, fmt.Errorf("tenant_store.global is required")
	}
	base := postgresConfigFromFile(cfg.Global)
	maxIdle := cfg.Global.MaxIdleConns
	maxOpen := cfg.Global.MaxOpenConns
	if maxIdle == 0 {
		maxIdle = cfg.MaxIdleConns
	}
	if maxOpen == 0 {
		maxOpen = cfg.MaxOpenConns
	}
	return &logstore.PostgresConfig{
		Host:            base.Host,
		Port:            base.Port,
		User:            base.User,
		Password:        base.Password,
		DBName:          base.DBName,
		SSLMode:         base.SSLMode,
		MaxIdleConns:    maxIdle,
		MaxOpenConns:    maxOpen,
		ConnMaxIdleTime: logStoreConnMaxIdleTime(cfg),
		ConnMaxLifetime: logStoreConnMaxLifetime(cfg),
	}, nil
}

// MergeLogsStorePostgresFromTenantStore fills unset logs_store postgres fields from
// tenant_store.global. Explicit logs_store.config values take precedence.
func MergeLogsStorePostgresFromTenantStore(pg *logstore.PostgresConfig, ts *TenantStoreFileConfig) error {
	if pg == nil {
		return fmt.Errorf("logs_store postgres config is nil")
	}
	defaults, err := LogStorePostgresConfigFromTenantStore(ts)
	if err != nil {
		if logsStorePostgresConfigComplete(pg) {
			return nil
		}
		return fmt.Errorf("logs_store postgres config is incomplete and %w", err)
	}
	envOrDefault := func(current, fallback *schemas.EnvVar) *schemas.EnvVar {
		if current != nil && current.GetValue() != "" {
			return current
		}
		return fallback
	}
	pg.Host = envOrDefault(pg.Host, defaults.Host)
	pg.Port = envOrDefault(pg.Port, defaults.Port)
	pg.User = envOrDefault(pg.User, defaults.User)
	pg.Password = envOrDefault(pg.Password, defaults.Password)
	pg.DBName = envOrDefault(pg.DBName, defaults.DBName)
	pg.SSLMode = envOrDefault(pg.SSLMode, defaults.SSLMode)
	if pg.MaxIdleConns == 0 {
		pg.MaxIdleConns = defaults.MaxIdleConns
	}
	if pg.MaxOpenConns == 0 {
		pg.MaxOpenConns = defaults.MaxOpenConns
	}
	if pg.ConnMaxIdleTime <= 0 {
		pg.ConnMaxIdleTime = defaults.ConnMaxIdleTime
	}
	if pg.ConnMaxLifetime <= 0 {
		pg.ConnMaxLifetime = defaults.ConnMaxLifetime
	}
	if !logsStorePostgresConfigComplete(pg) {
		return fmt.Errorf("logs_store postgres config is incomplete after applying tenant_store.global defaults")
	}
	return nil
}

func logsStorePostgresConfigComplete(pg *logstore.PostgresConfig) bool {
	if pg == nil {
		return false
	}
	return pg.Host != nil && pg.Host.GetValue() != "" &&
		pg.Port != nil && pg.Port.GetValue() != "" &&
		pg.User != nil && pg.User.GetValue() != "" &&
		pg.Password != nil && pg.Password.GetValue() != "" &&
		pg.DBName != nil && pg.DBName.GetValue() != "" &&
		pg.SSLMode != nil && pg.SSLMode.GetValue() != ""
}

func tenantPoolSettingsFromFile(cfg *TenantStoreFileConfig) configstore.PostgresPoolSettings {
	if cfg == nil {
		return configstore.PostgresPoolSettings{}
	}
	return configstore.PostgresPoolSettings{
		MaxIdleConns:    cfg.MaxIdleConns,
		MaxOpenConns:    cfg.MaxOpenConns,
		ConnMaxIdleTime: durationFromPositiveSeconds(cfg.ConnMaxIdleTimeSeconds),
		ConnMaxLifetime: durationFromPositiveSeconds(cfg.ConnMaxLifetimeSeconds),
	}
}

func logStoreConnMaxIdleTime(cfg *TenantStoreFileConfig) time.Duration {
	if cfg == nil {
		return 0
	}
	if cfg.Global != nil {
		if d := durationFromPositiveSeconds(cfg.Global.ConnMaxIdleTimeSeconds); d > 0 {
			return d
		}
	}
	return durationFromPositiveSeconds(cfg.ConnMaxIdleTimeSeconds)
}

func logStoreConnMaxLifetime(cfg *TenantStoreFileConfig) time.Duration {
	if cfg == nil {
		return 0
	}
	if cfg.Global != nil {
		if d := durationFromPositiveSeconds(cfg.Global.ConnMaxLifetimeSeconds); d > 0 {
			return d
		}
	}
	return durationFromPositiveSeconds(cfg.ConnMaxLifetimeSeconds)
}

func durationFromPositiveSeconds(seconds int) time.Duration {
	if seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// TenantPoolIdleTimeout returns how long an unused tenant pool is kept open.
// Defaults to 15 minutes when unset.
func TenantPoolIdleTimeout(cfg *TenantStoreFileConfig) time.Duration {
	if cfg == nil || cfg.PoolIdleTimeoutSeconds <= 0 {
		return tenantstore.DefaultPoolIdleTimeout
	}
	return time.Duration(cfg.PoolIdleTimeoutSeconds) * time.Second
}

// GetTenantIDFromContext is a convenience helper for handlers and plugins
// that need to read the tenant ID without importing core/schemas directly.
func GetTenantIDFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(schemas.BifrostContextKeyTenantID).(string)
	return v
}

// GetVirtualKeyFromContext returns the JWT virtualKey claim from context.
func GetVirtualKeyFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	if v, _ := ctx.Value(schemas.BifrostContextKeyGovernanceVirtualKeyID).(string); v != "" {
		return v
	}
	v, _ := ctx.Value(schemas.BifrostContextKeyVirtualKey).(string)
	return v
}

// InitTenantLogStores creates a per-tenant log store manager. Pools are opened on demand.
func InitTenantLogStores(ctx context.Context, holder *TenantStoreHolder, logsConfig *logstore.Config) error {
	if holder == nil || holder.GlobalDB == nil || logsConfig == nil || !logsConfig.Enabled {
		return nil
	}
	if logsConfig.Type != logstore.LogStoreTypePostgres {
		return nil
	}
	_ = ctx
	pool := tenantstore.LogStorePoolSettings{
		MaxIdleConns:    5,
		MaxOpenConns:    20,
		ConnMaxIdleTime: holder.PoolSettings.ConnMaxIdleTime,
		ConnMaxLifetime: holder.PoolSettings.ConnMaxLifetime,
	}
	if holder.PoolSettings.MaxIdleConns > 0 {
		pool.MaxIdleConns = holder.PoolSettings.MaxIdleConns
	}
	if holder.PoolSettings.MaxOpenConns > 0 {
		pool.MaxOpenConns = holder.PoolSettings.MaxOpenConns
	}
	if pg, ok := logsConfig.Config.(*logstore.PostgresConfig); ok && pg != nil {
		if pg.MaxIdleConns > 0 {
			pool.MaxIdleConns = pg.MaxIdleConns
		}
		if pg.MaxOpenConns > 0 {
			pool.MaxOpenConns = pg.MaxOpenConns
		}
		if pg.ConnMaxIdleTime > 0 {
			pool.ConnMaxIdleTime = pg.ConnMaxIdleTime
		}
		if pg.ConnMaxLifetime > 0 {
			pool.ConnMaxLifetime = pg.ConnMaxLifetime
		}
	}
	manager := tenantstore.NewTenantLogStoreManager(holder.GlobalDB, pool, logger)
	holder.LogStoreManager = manager
	return nil
}

// InitTenantAsyncJobStores creates an independent per-tenant async job store manager.
func InitTenantAsyncJobStores(ctx context.Context, holder *TenantStoreHolder) error {
	if holder == nil || holder.GlobalDB == nil {
		return nil
	}
	_ = ctx
	pool := asyncjob.PoolSettings{
		MaxIdleConns:    5,
		MaxOpenConns:    20,
		ConnMaxIdleTime: holder.PoolSettings.ConnMaxIdleTime,
		ConnMaxLifetime: holder.PoolSettings.ConnMaxLifetime,
	}
	if holder.PoolSettings.MaxIdleConns > 0 {
		pool.MaxIdleConns = holder.PoolSettings.MaxIdleConns
	}
	if holder.PoolSettings.MaxOpenConns > 0 {
		pool.MaxOpenConns = holder.PoolSettings.MaxOpenConns
	}
	holder.AsyncJobManager = tenantstore.NewTenantAsyncJobManager(holder.GlobalDB, pool, logger)
	return nil
}

// TenantGovernanceSyncInterval returns how often per-tenant governance stores
// should be refreshed from the database. Defaults to 10s when unset.
func TenantGovernanceSyncInterval(cfg *TenantStoreFileConfig) time.Duration {
	const defaultInterval = 10 * time.Second
	if cfg == nil || cfg.RefreshIntervalSeconds <= 0 {
		return defaultInterval
	}
	return time.Duration(cfg.RefreshIntervalSeconds) * time.Second
}

// TenantPathSkipsJWT returns true for routes that do not require tenant JWT.
func TenantPathSkipsJWT(path string) bool {
	path = strings.TrimSuffix(path, "/")
	if path == "" || path == "/" {
		return true
	}
	if path == "/health" || path == "/metrics" || path == "/favicon.ico" || path == "/login" {
		return true
	}
	if strings.HasPrefix(path, "/assets/") {
		return true
	}
	switch path {
	case "/api/session/is-auth-enabled",
		"/api/session/login",
		"/api/oauth/callback",
		"/api/version":
		return true
	}
	if strings.HasPrefix(path, "/api/scim/oauth/") {
		return true
	}
	if strings.HasPrefix(path, "/api/dev") {
		return true
	}
	return false
}
