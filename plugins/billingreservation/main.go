// Package billingreservation reserves MPilot wallet funds before an LLM provider call.
package billingreservation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	bifrost "github.com/maximhq/bifrost/core"
	"github.com/maximhq/bifrost/core/schemas"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/modelcatalog"
)

const (
	PluginName = "billing-reservation"

	reservationContextKey schemas.BifrostContextKey = "mpilot-billing-reservation"

	// defaultInputTokenAllowance is used when default_input_tokens is unset and the
	// prompt is not tokenized. The hold prices that allowance at the model's output
	// rate so a large prompt cannot pass a reservation sized only for completion tokens.
	defaultInputTokenAllowance = 10_000
	// defaultMaxOutputTokenAllowance is used when the request, model estimate, and
	// default_max_output_tokens are all unset.
	defaultMaxOutputTokenAllowance = 10_000
	// minAudioBytesPerSecond is an 8 kHz 8-bit mono floor. Compressed audio is
	// shorter than this bound, so a duration hold cannot settle above it.
	minAudioBytesPerSecond = 8_000
	// defaultAudioDurationSeconds covers a transcription whose bytes are not on the request.
	defaultAudioDurationSeconds = 600
	// maxAudioDurationSeconds caps a hold when the file or text implies a longer clip.
	maxAudioDurationSeconds = 4 * 60 * 60
	// speechCharsPerSecond is slower than typical speech, so per-second TTS holds
	// cover the audio a character count can produce.
	speechCharsPerSecond = 5
	// maxImageCount limits how far a caller-supplied image count can scale a hold.
	maxImageCount = 100
	// defaultHoldTTLSeconds keeps an ACTIVE hold through a long provider call and the
	// rating capture that follows. MPilot expires every ACTIVE hold, including one whose
	// provider call is still in flight.
	defaultHoldTTLSeconds = 3600
	// maxHoldTTLSeconds matches WalletHoldService's one-day cap.
	maxHoldTTLSeconds = 86400

	defaultReservePath = "/api/v1/wallet-holds"
)

// Config configures the MPilot wallet-hold API.
type Config struct {
	BaseURL                string                   `json:"base_url"`
	ReservePath            string                   `json:"reserve_path"`
	TimeoutMS              int                      `json:"timeout_ms"`
	FailClosed             *bool                    `json:"fail_closed"`
	HoldTTLSeconds         int                      `json:"hold_ttl_seconds"`
	DefaultInputTokens     int                      `json:"default_input_tokens"`
	DefaultMaxOutputTokens int                      `json:"default_max_output_tokens"`
	ModelEstimates         map[string]ModelEstimate `json:"model_estimates"`
	// TenantFunding is used only when no FundingResolver is wired (the governance plugin is not loaded).
	TenantFunding map[string]TenantFunding `json:"tenant_funding"`
	// AllowOverage lets rating debit usage that costs more than the hold, which can take the wallet below
	// zero. Defaults to true: when false, rating rejects such usage and the request is not debited.
	AllowOverage      *bool             `json:"allow_overage,omitempty"`
	Authorization     *schemas.EnvVar   `json:"authorization,omitempty"`
	AdditionalHeaders map[string]string `json:"additional_headers,omitempty"`
	// BalanceRedis, when set, reserves and releases holds directly in the Redis that holds MPilot's
	// live wallet balances. base_url stays required: the wallet-hold API serves every call that
	// cannot run in Redis (an unseeded tenant, or a hold that still lives in Postgres).
	BalanceRedis *BalanceRedisConfig `json:"balance_redis,omitempty"`
}

// FundingResolver finds the account and wallet rating will debit for a request.
type FundingResolver interface {
	// ResolvePrepaidFunding returns prepaid = false when the billing account is postpaid.
	ResolvePrepaidFunding(ctx context.Context, orgID, provider, model string) (accountID, walletID string, prepaid bool, err error)
}

// TenantFunding is the prepaid wallet rating will charge.
// wallet_id must be that wallet: the service wallet when one exists, otherwise
// the account wallet with no service. A different wallet is ignored at capture
// and the usage is direct-debited.
type TenantFunding struct {
	AccountID      string `json:"account_id"`
	WalletID       string `json:"wallet_id"`
	CurrencyID     string `json:"currency_id,omitempty"`
	PricingVersion string `json:"pricing_version,omitempty"`
}

// ModelEstimate overrides catalog pricing for a provider/model key
// (for example, "openai/gpt-4o-mini") and supplies a safe output bound.
type ModelEstimate struct {
	InputCostPerToken  *float64 `json:"input_cost_per_token,omitempty"`
	OutputCostPerToken *float64 `json:"output_cost_per_token,omitempty"`
	MaxOutputTokens    int      `json:"max_output_tokens,omitempty"`
}

type estimate struct {
	inputTokens        int
	outputTokens       int
	inputCostPerToken  float64
	outputCostPerToken float64
	// operationAmount is the full hold for embeddings, speech, transcription,
	// and images. Text completions leave it nil and use the token fields.
	operationAmount *float64
}

type reservation struct {
	ID        string
	WalletID  string
	TenantID  string
	RequestID string
	Amount    string
	Resource  string
	Released  bool
	// OutputDelivered is set once a non-error response or stream chunk has passed
	// through PostLLMHook. After that, core cannot start another fallback attempt.
	OutputDelivered bool
}

type reserveRequest struct {
	AccountID    string `json:"accountId"`
	WalletID     string `json:"walletId"`
	RequestID    string `json:"requestId"`
	Amount       string `json:"amount"`
	TTLSeconds   int    `json:"ttlSeconds"`
	AllowOverage bool   `json:"allowOverage"`
}

// Plugin implements the LLM hook surface. Reservation happens in PreLLMHook,
// which is the closest public hook to provider execution after routing/cache
// plugin decisions have completed.
type Plugin struct {
	config  Config
	baseURL *url.URL
	client  *http.Client
	catalog *modelcatalog.ModelCatalog
	logger  schemas.Logger

	// redisHolds is set when balance_redis is configured.
	redisHolds       *redisHoldStore
	publisherMu      sync.RWMutex
	balancePublisher BalanceEventPublisher
	fundingResolver  FundingResolver
	// kafkaPausedUntil maps a tenant id to the time.Time until which its hold updates skip Kafka.
	kafkaPausedUntil sync.Map
}

func Init(config *Config, catalog *modelcatalog.ModelCatalog, logger schemas.Logger) (*Plugin, error) {
	if config == nil {
		return nil, fmt.Errorf("config is required")
	}
	normalized := *config
	normalized.BaseURL = strings.TrimRight(strings.TrimSpace(normalized.BaseURL), "/")
	if normalized.BaseURL == "" {
		return nil, fmt.Errorf("base_url is required")
	}
	baseURL, err := url.Parse(normalized.BaseURL)
	if err != nil || baseURL.Scheme == "" || baseURL.Host == "" {
		return nil, fmt.Errorf("base_url must be an absolute URL")
	}
	if err := validateRelativePath(&normalized.ReservePath, defaultReservePath); err != nil {
		return nil, fmt.Errorf("reserve_path: %w", err)
	}
	if normalized.TimeoutMS <= 0 {
		normalized.TimeoutMS = 500
	}
	if normalized.TimeoutMS > 5000 {
		return nil, fmt.Errorf("timeout_ms must not exceed 5000")
	}
	if normalized.HoldTTLSeconds <= 0 {
		normalized.HoldTTLSeconds = defaultHoldTTLSeconds
	}
	if normalized.HoldTTLSeconds > maxHoldTTLSeconds {
		return nil, fmt.Errorf("hold_ttl_seconds must not exceed %d", maxHoldTTLSeconds)
	}
	if normalized.DefaultMaxOutputTokens <= 0 {
		normalized.DefaultMaxOutputTokens = defaultMaxOutputTokenAllowance
	}
	if normalized.ModelEstimates == nil {
		normalized.ModelEstimates = make(map[string]ModelEstimate)
	}
	if normalized.TenantFunding == nil {
		normalized.TenantFunding = make(map[string]TenantFunding)
	}
	if normalized.AdditionalHeaders == nil {
		normalized.AdditionalHeaders = make(map[string]string)
	}

	var redisHolds *redisHoldStore
	if normalized.BalanceRedis != nil {
		redisHolds, err = newRedisHoldStore(normalized.BalanceRedis)
		if err != nil {
			return nil, err
		}
	}

	return &Plugin{
		redisHolds: redisHolds,
		config:     normalized,
		baseURL:    baseURL,
		client: &http.Client{
			Timeout: time.Duration(normalized.TimeoutMS) * time.Millisecond,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				Proxy:                 http.ProxyFromEnvironment,
				MaxIdleConns:          20,
				MaxIdleConnsPerHost:   10,
				IdleConnTimeout:       30 * time.Second,
				TLSHandshakeTimeout:   2 * time.Second,
				ResponseHeaderTimeout: time.Duration(normalized.TimeoutMS) * time.Millisecond,
			},
		},
		catalog: catalog,
		logger:  logger,
	}, nil
}

func validateRelativePath(path *string, defaultPath string) error {
	if strings.TrimSpace(*path) == "" {
		*path = defaultPath
	}
	parsed, err := url.Parse(*path)
	if err != nil || !strings.HasPrefix(*path, "/") || parsed.IsAbs() || parsed.Host != "" {
		return fmt.Errorf("must be a relative absolute path")
	}
	return nil
}

func (p *Plugin) GetName() string { return PluginName }

func (p *Plugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if ctx == nil || req == nil {
		return req, nil, nil
	}
	provider, model, _ := req.GetRequestFields()
	if provider == "" || model == "" {
		return req, nil, nil // metadata operations do not reserve a model balance.
	}
	requestID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyRequestID)
	tenantID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyTenantID)
	if requestID == "" || tenantID == "" {
		return p.rejectOrSkip(req, "request_id and tenant_id are required for balance reservation")
	}
	funding, prepaid, err := p.funding(ctx, tenantID, string(provider), model)
	if err != nil {
		return p.rejectOrSkip(req, err.Error())
	}
	budgetBuckets := p.budgetBuckets(ctx)
	if !prepaid && len(budgetBuckets) == 0 && ctx.Value(budgetHoldContextKey) == nil {
		return req, nil, nil // rating debits no wallet for a postpaid account.
	}
	estimated, err := p.estimate(req, provider, model)
	if err != nil {
		if !prepaid {
			// Governance checked the budgets against their spend. Only requests in flight are not counted.
			p.logger.Warn("budget hold skipped: %v", err)
			return req, nil, nil
		}
		return p.rejectOrSkip(req, err.Error())
	}
	resource := string(provider) + "/" + model
	amount := estimated.amount()
	if err := p.holdBudgets(ctx, tenantID, requestID, amount, budgetBuckets); err != nil {
		var exceeded *budgetExceededError
		switch {
		case isRedisUnreachable(err):
			p.passUnchecked(ctx, err)
			return req, nil, nil // the wallet hold needs the same Redis.
		case errors.As(err, &exceeded):
			return req, budgetHoldRejection(err), nil
		case errors.Is(err, errRedisBalancesUnavailable):
			p.logger.Error("budget hold skipped: tenant %s is not in Redis for bucket_count %d", tenantID, p.redisHolds.bucketCount)
		case p.failClosed():
			return req, budgetHoldRejection(err), nil
		default:
			p.logger.Warn("budget hold skipped: %v", err)
		}
	}
	if !prepaid {
		return req, nil, nil
	}
	if existing, _ := ctx.Value(reservationContextKey).(*reservation); existing != nil && !existing.Released {
		// Fallbacks re-run PreLLMHook on the same context and request ID. Reuse the hold
		// when the new estimate fits and rating would debit the same wallet. A costlier model, or
		// one billed to another wallet, releases that hold and reserves the full new amount:
		// wallet holds have no increase operation, and a RELEASED row does not block a new hold
		// for the same request ID.
		fits, cmpErr := amountLessOrEqual(amount, existing.Amount)
		if cmpErr != nil {
			return p.rejectOrSkip(req, cmpErr.Error())
		}
		if fits && existing.WalletID == funding.WalletID {
			existing.Resource = resource
			return req, nil, nil
		}
		status, replaceErr := p.replaceHold(ctx, existing, funding, tenantID, requestID, amount, resource)
		if replaceErr != nil {
			if isRedisUnreachable(replaceErr) {
				p.passUnchecked(ctx, replaceErr)
				return req, nil, nil
			}
			if p.failClosed() {
				// Allow cheaper remaining fallbacks to try. A failed release leaves the
				// original hold in place; a failed re-reserve clears it.
				return req, &schemas.LLMPluginShortCircuit{Error: reservationErrorAllowFallbacks(status, replaceErr.Error())}, nil
			}
			p.logger.Warn("billing reservation replace skipped: %v", replaceErr)
			return req, nil, nil
		}
		return req, nil, nil
	}
	// One reserve creates an ACTIVE hold. Rating captures it when InferenceUsage
	// carries this same request ID. There is no follow-up start or settle call.
	holdID, status, err := p.reserve(ctx, tenantID, p.reservePayload(funding, requestID, amount))
	if err != nil {
		if isRedisUnreachable(err) {
			p.passUnchecked(ctx, err)
			return req, nil, nil
		}
		if p.failClosed() {
			return req, &schemas.LLMPluginShortCircuit{Error: reservationError(status, err.Error())}, nil
		}
		p.logger.Warn("billing reservation skipped: %v", err)
		return req, nil, nil
	}
	// This custom key lets other gateway plugins inspect the opaque hold
	// without changing Bifrost's request ID. Governance continues to publish that
	// unchanged ID in InferenceUsage, which MPilot Rating uses for capture.
	ctx.SetValue(reservationContextKey, &reservation{
		ID: holdID, WalletID: funding.WalletID, TenantID: tenantID, RequestID: requestID, Amount: amount, Resource: resource,
	})
	return req, nil, nil
}

// PostLLMHook does not release a successful provider call. Rating captures the
// ACTIVE wallet hold and drops the budget hold from the InferenceUsage event, and this hook runs before governance
// publishes that event. A terminal failure with no token usage is abandoned, so
// the hold is released instead of waiting for expiry.
func (p *Plugin) PostLLMHook(ctx *schemas.BifrostContext, result *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if ctx == nil {
		return result, bifrostErr, nil
	}
	existing, _ := ctx.Value(reservationContextKey).(*reservation)
	budgets, _ := ctx.Value(budgetHoldContextKey).(*budgetHold)
	if bifrostErr == nil {
		// A non-error response or stream chunk means the client has received output.
		// Core only retries or falls back on setup and first-chunk errors, so any
		// later error is terminal even when fallbacks remain.
		if existing != nil && result != nil {
			existing.OutputDelivered = true
		}
		if budgets != nil && result != nil {
			budgets.outputDelivered = true
		}
		return result, bifrostErr, nil
	}
	outputDelivered := (existing != nil && existing.OutputDelivered) || (budgets != nil && budgets.outputDelivered)
	if responseHasTokenUsage(result) || attemptWillBeRetried(ctx, bifrostErr, outputDelivered) {
		return result, bifrostErr, nil
	}
	if budgets != nil {
		p.releaseBudgets(ctx, budgets)
	}
	if existing == nil || existing.Released || existing.ID == "" {
		return result, bifrostErr, nil
	}
	if _, err := p.release(ctx, existing.TenantID, existing.ID, existing.RequestID); err != nil {
		p.logger.Warn("billing reservation release skipped: %v", err)
		return result, bifrostErr, nil
	}
	existing.Released = true
	ctx.SetValue(reservationContextKey, nil)
	return result, bifrostErr, nil
}

func (p *Plugin) Cleanup() error {
	if p.redisHolds != nil {
		_ = p.redisHolds.close()
	}
	if transport, ok := p.client.Transport.(*http.Transport); ok {
		transport.CloseIdleConnections()
	}
	return nil
}

// SetFundingResolver wires the lookup of the wallet rating will debit. It replaces tenant_funding.
func (p *Plugin) SetFundingResolver(resolver FundingResolver) {
	p.publisherMu.Lock()
	defer p.publisherMu.Unlock()
	p.fundingResolver = resolver
}

// funding returns the account and wallet to hold funds on, or prepaid = false when there is none to hold.
func (p *Plugin) funding(ctx context.Context, tenantID, provider, model string) (funding TenantFunding, prepaid bool, err error) {
	p.publisherMu.RLock()
	resolver := p.fundingResolver
	p.publisherMu.RUnlock()
	if resolver == nil {
		funding = p.config.TenantFunding[tenantID]
		if strings.TrimSpace(funding.AccountID) == "" || strings.TrimSpace(funding.WalletID) == "" {
			return TenantFunding{}, false, fmt.Errorf("tenant funding configuration is unavailable for balance reservation")
		}
		return funding, true, nil
	}
	// The organization the usage event is published with, so rating resolves the same account.
	orgID := bifrost.GetStringFromContext(ctx, schemas.BifrostContextKeyGovernanceOrgID)
	if strings.TrimSpace(orgID) == "" {
		return TenantFunding{}, false, fmt.Errorf("organization is required to find the prepaid wallet")
	}
	accountID, walletID, prepaid, err := resolver.ResolvePrepaidFunding(ctx, orgID, provider, model)
	if err != nil {
		return TenantFunding{}, false, fmt.Errorf("prepaid wallet could not be resolved: %w", err)
	}
	return TenantFunding{AccountID: accountID, WalletID: walletID}, prepaid, nil
}

func (p *Plugin) reservePayload(funding TenantFunding, requestID, amount string) reserveRequest {
	return reserveRequest{
		AccountID:    funding.AccountID,
		WalletID:     funding.WalletID,
		RequestID:    requestID,
		Amount:       amount,
		TTLSeconds:   p.config.HoldTTLSeconds,
		AllowOverage: p.config.AllowOverage == nil || *p.config.AllowOverage,
	}
}

func (p *Plugin) failClosed() bool {
	return p.config.FailClosed == nil || *p.config.FailClosed
}

func (p *Plugin) rejectOrSkip(req *schemas.BifrostRequest, message string) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if !p.failClosed() {
		p.logger.Warn("billing reservation skipped: %s", message)
		return req, nil, nil
	}
	return req, &schemas.LLMPluginShortCircuit{Error: reservationError(http.StatusServiceUnavailable, message)}, nil
}

func reservationError(status int, message string) *schemas.BifrostError {
	return reservationErrorWithFallback(status, message, false)
}

func reservationErrorAllowFallbacks(status int, message string) *schemas.BifrostError {
	return reservationErrorWithFallback(status, message, true)
}

func reservationErrorWithFallback(status int, message string, allowFallbacks bool) *schemas.BifrostError {
	if status < 400 || status > 599 {
		status = http.StatusServiceUnavailable
	}
	return &schemas.BifrostError{
		Type:           bifrost.Ptr("billing_reservation_failed"),
		StatusCode:     bifrost.Ptr(status),
		Error:          &schemas.ErrorField{Message: message},
		AllowFallbacks: bifrost.Ptr(allowFallbacks),
	}
}

func amountLessOrEqual(left, right string) (bool, error) {
	leftAmount, okLeft := new(big.Rat).SetString(strings.TrimSpace(left))
	rightAmount, okRight := new(big.Rat).SetString(strings.TrimSpace(right))
	if !okLeft || !okRight {
		return false, fmt.Errorf("authorized amount comparison failed")
	}
	return leftAmount.Cmp(rightAmount) <= 0, nil
}

func amountDelta(target, current string) (string, error) {
	targetAmount, okTarget := new(big.Rat).SetString(strings.TrimSpace(target))
	currentAmount, okCurrent := new(big.Rat).SetString(strings.TrimSpace(current))
	if !okTarget || !okCurrent {
		return "", fmt.Errorf("authorized amount comparison failed")
	}
	delta := new(big.Rat).Sub(targetAmount, currentAmount)
	if delta.Sign() <= 0 {
		return "", fmt.Errorf("increase requires a positive additional amount")
	}
	return delta.FloatString(8), nil
}

// attemptWillBeRetried reports whether Bifrost will dispatch another fallback for
// this failed attempt. PostLLMHook must not release the hold in that case.
// A cancellation is terminal even when fallbacks remain, and so is any error after
// output has started streaming: core only retries or falls back on setup and
// first-chunk errors.
func attemptWillBeRetried(ctx context.Context, err *schemas.BifrostError, outputDelivered bool) bool {
	if err == nil || outputDelivered {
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

func responseHasTokenUsage(result *schemas.BifrostResponse) bool {
	prompt, completion := tokenCounts(result)
	return prompt > 0 || completion > 0
}

func tokenCounts(result *schemas.BifrostResponse) (promptTokens, completionTokens int) {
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

func (p *Plugin) estimate(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	switch billableRequestType(req) {
	case schemas.EmbeddingRequest:
		return p.estimateEmbedding(req, provider, model)
	case schemas.SpeechRequest:
		return p.estimateSpeech(req, provider, model)
	case schemas.TranscriptionRequest:
		return p.estimateTranscription(req, provider, model)
	case schemas.ImageGenerationRequest, schemas.ImageEditRequest, schemas.ImageVariationRequest:
		return p.estimateImage(req, provider, model)
	default:
		return p.estimateText(req, provider, model)
	}
}

func (p *Plugin) estimateText(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	entry := p.modelEstimate(provider, model)
	inputRate, outputRate := entry.InputCostPerToken, entry.OutputCostPerToken
	if (inputRate == nil || outputRate == nil) && p.catalog != nil {
		catalogInput, catalogOutput := p.catalog.GetChatTokenRates(string(provider), model)
		if inputRate == nil {
			inputRate = catalogInput
		}
		if outputRate == nil {
			outputRate = catalogOutput
		}
	}
	if inputRate == nil || outputRate == nil {
		return estimate{}, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	outputTokens := requestedMaxOutputTokens(req)
	if outputTokens <= 0 {
		outputTokens = entry.MaxOutputTokens
	}
	if outputTokens <= 0 {
		outputTokens = p.config.DefaultMaxOutputTokens
	}
	if outputTokens <= 0 {
		return estimate{}, fmt.Errorf("max output tokens are unavailable for %s/%s", provider, model)
	}
	if p.config.DefaultInputTokens < 0 || outputTokens < 0 {
		return estimate{}, fmt.Errorf("token estimates cannot be negative")
	}
	inputTokens := p.config.DefaultInputTokens
	inputCostPerToken := *inputRate
	if inputTokens == 0 {
		// Prompt inspection is unavailable here; reserve a conservative input
		// floor of output_cost_per_token * 10_000 so settlement cannot exceed a
		// hold that ignored prompt size.
		inputTokens = defaultInputTokenAllowance
		inputCostPerToken = *outputRate
	}
	return estimate{inputTokens: inputTokens, outputTokens: outputTokens, inputCostPerToken: inputCostPerToken, outputCostPerToken: *outputRate}, nil
}

func (p *Plugin) estimateEmbedding(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	entry := p.modelEstimate(provider, model)
	pricing, err := p.pricingRow(provider, model, schemas.EmbeddingRequest, entry)
	if err != nil {
		return estimate{}, err
	}
	tokens := embeddingTokenCount(req)
	if tokens <= 0 {
		tokens, err = p.inputTokenAllowance()
		if err != nil {
			return estimate{}, err
		}
	}
	cost, ok := modelcatalog.EstimateResolvedCost(pricing, schemas.EmbeddingRequest, modelcatalog.OperationBound{
		InputTokens:     tokens,
		InputCharacters: embeddingCharacters(req),
	})
	if !ok {
		return estimate{}, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	return operationEstimate(cost), nil
}

func (p *Plugin) estimateSpeech(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	entry := p.modelEstimate(provider, model)
	pricing, err := p.pricingRow(provider, model, schemas.SpeechRequest, entry)
	if err != nil {
		return estimate{}, err
	}
	chars := speechCharacters(req)
	if chars <= 0 {
		chars, err = p.inputTokenAllowance()
		if err != nil {
			return estimate{}, err
		}
	}
	outputTokens, err := p.outputTokenAllowance(entry, pricing)
	if err != nil {
		return estimate{}, err
	}
	cost, ok := modelcatalog.EstimateResolvedCost(pricing, schemas.SpeechRequest, modelcatalog.OperationBound{
		OutputTokens:    outputTokens,
		InputCharacters: chars,
		AudioSeconds:    speechSeconds(chars),
	})
	if !ok {
		return estimate{}, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	return operationEstimate(cost), nil
}

func (p *Plugin) estimateTranscription(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	entry := p.modelEstimate(provider, model)
	pricing, err := p.pricingRow(provider, model, schemas.TranscriptionRequest, entry)
	if err != nil {
		return estimate{}, err
	}
	inputTokens, err := p.inputTokenAllowance()
	if err != nil {
		return estimate{}, err
	}
	outputTokens, err := p.outputTokenAllowance(entry, pricing)
	if err != nil {
		return estimate{}, err
	}
	var file []byte
	if req != nil && req.TranscriptionRequest != nil && req.TranscriptionRequest.Input != nil {
		file = req.TranscriptionRequest.Input.File
	}
	cost, ok := modelcatalog.EstimateResolvedCost(pricing, schemas.TranscriptionRequest, modelcatalog.OperationBound{
		InputTokens:  inputTokens,
		OutputTokens: outputTokens,
		AudioSeconds: transcriptionSeconds(file),
	})
	if !ok {
		return estimate{}, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	return operationEstimate(cost), nil
}

func (p *Plugin) estimateImage(req *schemas.BifrostRequest, provider schemas.ModelProvider, model string) (estimate, error) {
	requestType := imageRequestType(req)
	entry := p.modelEstimate(provider, model)
	pricing, err := p.pricingRow(provider, model, requestType, entry)
	if err != nil {
		return estimate{}, err
	}
	outputImages, inputImages, size, quality := imageRequestBounds(req)
	inputTokens, err := p.inputTokenAllowance()
	if err != nil {
		return estimate{}, err
	}
	outputTokens, err := p.outputTokenAllowance(entry, pricing)
	if err != nil {
		return estimate{}, err
	}
	cost, ok := modelcatalog.EstimateResolvedCost(pricing, requestType, modelcatalog.OperationBound{
		InputTokens:  scaleAllowance(inputTokens, inputImages),
		OutputTokens: scaleAllowance(outputTokens, outputImages),
		OutputImages: outputImages,
		InputImages:  inputImages,
		ImageSize:    size,
		ImageQuality: quality,
	})
	if !ok {
		return estimate{}, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	return operationEstimate(cost), nil
}

func (p *Plugin) modelEstimate(provider schemas.ModelProvider, model string) ModelEstimate {
	if entry, ok := p.config.ModelEstimates[string(provider)+"/"+model]; ok {
		return entry
	}
	return p.config.ModelEstimates[model]
}

func (p *Plugin) pricingRow(provider schemas.ModelProvider, model string, requestType schemas.RequestType, entry ModelEstimate) (*configstoreTables.TableModelPricing, error) {
	var pricing *configstoreTables.TableModelPricing
	if p.catalog != nil {
		pricing = p.catalog.ResolvePricing(string(provider), model, requestType)
	}
	pricing = overlayTokenRates(pricing, entry)
	if pricing == nil {
		return nil, fmt.Errorf("pricing is unavailable for %s/%s", provider, model)
	}
	return pricing, nil
}

func overlayTokenRates(pricing *configstoreTables.TableModelPricing, entry ModelEstimate) *configstoreTables.TableModelPricing {
	if entry.InputCostPerToken == nil && entry.OutputCostPerToken == nil {
		return pricing
	}
	row := configstoreTables.TableModelPricing{}
	if pricing != nil {
		row = *pricing
	}
	if entry.InputCostPerToken != nil {
		row.InputCostPerToken = entry.InputCostPerToken
	}
	if entry.OutputCostPerToken != nil {
		row.OutputCostPerToken = entry.OutputCostPerToken
	}
	return &row
}

func (p *Plugin) inputTokenAllowance() (int, error) {
	if p.config.DefaultInputTokens < 0 {
		return 0, fmt.Errorf("token estimates cannot be negative")
	}
	if p.config.DefaultInputTokens == 0 {
		return defaultInputTokenAllowance, nil
	}
	return p.config.DefaultInputTokens, nil
}

func (p *Plugin) outputTokenAllowance(entry ModelEstimate, pricing *configstoreTables.TableModelPricing) (int, error) {
	outputTokens := entry.MaxOutputTokens
	if outputTokens <= 0 && pricing != nil && pricing.MaxOutputTokens != nil {
		outputTokens = *pricing.MaxOutputTokens
	}
	if outputTokens <= 0 {
		outputTokens = p.config.DefaultMaxOutputTokens
	}
	if outputTokens <= 0 {
		outputTokens = defaultMaxOutputTokenAllowance
	}
	if outputTokens < 0 {
		return 0, fmt.Errorf("token estimates cannot be negative")
	}
	return outputTokens, nil
}

func operationEstimate(cost float64) estimate {
	return estimate{operationAmount: &cost}
}

func requestedMaxOutputTokens(req *schemas.BifrostRequest) int {
	switch {
	case req.ChatRequest != nil && req.ChatRequest.Params != nil && req.ChatRequest.Params.MaxCompletionTokens != nil:
		return *req.ChatRequest.Params.MaxCompletionTokens
	case req.TextCompletionRequest != nil && req.TextCompletionRequest.Params != nil && req.TextCompletionRequest.Params.MaxTokens != nil:
		return *req.TextCompletionRequest.Params.MaxTokens
	case req.ResponsesRequest != nil && req.ResponsesRequest.Params != nil && req.ResponsesRequest.Params.MaxOutputTokens != nil:
		return *req.ResponsesRequest.Params.MaxOutputTokens
	default:
		return 0
	}
}

func (e estimate) amount() string {
	// MPilot accepts a decimal string as BigDecimal. Never send the binary floating-point
	// representation used by the model catalog as the financial authorization amount.
	value := float64(e.inputTokens)*e.inputCostPerToken + float64(e.outputTokens)*e.outputCostPerToken
	if e.operationAmount != nil {
		value = *e.operationAmount
	}
	return strconv.FormatFloat(value, 'f', 8, 64)
}

func billableRequestType(req *schemas.BifrostRequest) schemas.RequestType {
	if req == nil {
		return ""
	}
	if req.RequestType != "" {
		return normalizeBillableRequestType(req.RequestType)
	}
	switch {
	case req.TextCompletionRequest != nil:
		return schemas.TextCompletionRequest
	case req.ChatRequest != nil:
		return schemas.ChatCompletionRequest
	case req.ResponsesRequest != nil:
		return schemas.ResponsesRequest
	case req.EmbeddingRequest != nil:
		return schemas.EmbeddingRequest
	case req.SpeechRequest != nil:
		return schemas.SpeechRequest
	case req.TranscriptionRequest != nil:
		return schemas.TranscriptionRequest
	case req.ImageGenerationRequest != nil:
		return schemas.ImageGenerationRequest
	case req.ImageEditRequest != nil:
		return schemas.ImageEditRequest
	case req.ImageVariationRequest != nil:
		return schemas.ImageVariationRequest
	default:
		return schemas.ChatCompletionRequest
	}
}

func normalizeBillableRequestType(requestType schemas.RequestType) schemas.RequestType {
	switch requestType {
	case schemas.TextCompletionStreamRequest:
		return schemas.TextCompletionRequest
	case schemas.ChatCompletionStreamRequest:
		return schemas.ChatCompletionRequest
	case schemas.ResponsesStreamRequest, schemas.WebSocketResponsesRequest:
		return schemas.ResponsesRequest
	case schemas.SpeechStreamRequest:
		return schemas.SpeechRequest
	case schemas.TranscriptionStreamRequest:
		return schemas.TranscriptionRequest
	case schemas.ImageGenerationStreamRequest:
		return schemas.ImageGenerationRequest
	case schemas.ImageEditStreamRequest:
		return schemas.ImageEditRequest
	default:
		return requestType
	}
}

func embeddingTokenCount(req *schemas.BifrostRequest) int {
	if req == nil || req.EmbeddingRequest == nil || req.EmbeddingRequest.Input == nil {
		return 0
	}
	input := req.EmbeddingRequest.Input
	if len(input.Embedding) > 0 {
		return len(input.Embedding)
	}
	count := 0
	for _, row := range input.Embeddings {
		count += len(row)
	}
	return count
}

func embeddingCharacters(req *schemas.BifrostRequest) int {
	if req == nil || req.EmbeddingRequest == nil || req.EmbeddingRequest.Input == nil {
		return 0
	}
	input := req.EmbeddingRequest.Input
	if input.Text != nil {
		return utf8.RuneCountInString(*input.Text)
	}
	count := 0
	for _, text := range input.Texts {
		count += utf8.RuneCountInString(text)
	}
	return count
}

func speechCharacters(req *schemas.BifrostRequest) int {
	if req == nil || req.SpeechRequest == nil || req.SpeechRequest.Input == nil {
		return 0
	}
	return utf8.RuneCountInString(req.SpeechRequest.Input.Input)
}

func speechSeconds(characters int) int {
	if characters <= 0 {
		return 1
	}
	seconds := characters / speechCharsPerSecond
	if seconds < 1 {
		seconds = 1
	}
	if seconds > maxAudioDurationSeconds {
		return maxAudioDurationSeconds
	}
	return seconds
}

func transcriptionSeconds(file []byte) int {
	if len(file) == 0 {
		return defaultAudioDurationSeconds
	}
	seconds := (len(file) + minAudioBytesPerSecond - 1) / minAudioBytesPerSecond
	if seconds < 1 {
		seconds = 1
	}
	if seconds > maxAudioDurationSeconds {
		return maxAudioDurationSeconds
	}
	return seconds
}

func imageRequestType(req *schemas.BifrostRequest) schemas.RequestType {
	switch billableRequestType(req) {
	case schemas.ImageEditRequest:
		return schemas.ImageEditRequest
	case schemas.ImageVariationRequest:
		return schemas.ImageVariationRequest
	default:
		return schemas.ImageGenerationRequest
	}
}

func imageRequestBounds(req *schemas.BifrostRequest) (outputImages, inputImages int, size, quality string) {
	outputImages = 1
	if req == nil {
		return outputImages, 0, "", ""
	}
	switch {
	case req.ImageGenerationRequest != nil:
		if params := req.ImageGenerationRequest.Params; params != nil {
			outputImages = positiveCount(params.N, 1)
			inputImages = len(params.InputImages)
			size, quality = stringValue(params.Size), stringValue(params.Quality)
		}
	case req.ImageEditRequest != nil:
		if req.ImageEditRequest.Input != nil {
			inputImages = len(req.ImageEditRequest.Input.Images)
		}
		if params := req.ImageEditRequest.Params; params != nil {
			outputImages = positiveCount(params.N, 1)
			size, quality = stringValue(params.Size), stringValue(params.Quality)
		}
	case req.ImageVariationRequest != nil:
		if req.ImageVariationRequest.Input != nil {
			inputImages = 1
		}
		if params := req.ImageVariationRequest.Params; params != nil {
			outputImages = positiveCount(params.N, 1)
			size = stringValue(params.Size)
		}
	}
	return capImageCount(outputImages), capImageCount(inputImages), size, quality
}

func positiveCount(value *int, fallback int) int {
	if value == nil || *value <= 0 {
		return fallback
	}
	return *value
}

func capImageCount(count int) int {
	if count < 0 {
		return 0
	}
	if count > maxImageCount {
		return maxImageCount
	}
	return count
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func scaleAllowance(allowance, count int) int {
	if count <= 1 || allowance <= 0 {
		return allowance
	}
	scaled := allowance * count
	if scaled/count != allowance {
		return allowance
	}
	return scaled
}

// reserve places a hold in Redis when balance_redis is configured, and through the wallet-hold API
// otherwise or when the call cannot run in Redis.
func (p *Plugin) reserve(ctx context.Context, tenantID string, payload reserveRequest) (string, int, error) {
	holdID, status, err := p.reserveInRedis(ctx, tenantID, payload)
	if !errors.Is(err, errRedisBalancesUnavailable) {
		return holdID, status, err
	}
	return p.reserveOverHTTP(ctx, payload)
}

func (p *Plugin) reserveOverHTTP(ctx context.Context, payload reserveRequest) (string, int, error) {
	body, status, err := p.post(ctx, p.config.ReservePath, payload.RequestID, payload.RequestID, payload)
	if err != nil {
		return "", status, err
	}
	var response struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &response); err != nil || strings.TrimSpace(response.ID) == "" {
		return "", status, fmt.Errorf("reserve response did not include id")
	}
	return response.ID, status, nil
}

// replaceHold releases the current ACTIVE hold and reserves the full new amount
// on the same request ID. The in-memory hold is cleared once release succeeds, so
// a failed re-reserve cannot be reused by a later fallback.
func (p *Plugin) replaceHold(ctx *schemas.BifrostContext, existing *reservation, funding TenantFunding, tenantID, requestID, amount, resource string) (int, error) {
	status, err := p.release(ctx, tenantID, existing.ID, requestID)
	if err != nil {
		return status, err
	}
	ctx.SetValue(reservationContextKey, nil)
	holdID, status, err := p.reserve(ctx, tenantID, p.reservePayload(funding, requestID, amount))
	if err != nil {
		return status, err
	}
	ctx.SetValue(reservationContextKey, &reservation{
		ID: holdID, WalletID: funding.WalletID, TenantID: tenantID, RequestID: requestID, Amount: amount, Resource: resource,
	})
	return status, nil
}

// release frees a hold in Redis when balance_redis is configured and the hold lives there, and
// through the wallet-hold API otherwise.
func (p *Plugin) release(ctx context.Context, tenantID, holdID, requestID string) (int, error) {
	status, err := p.releaseInRedis(ctx, tenantID, holdID)
	if !errors.Is(err, errRedisBalancesUnavailable) {
		return status, err
	}
	return p.releaseOverHTTP(ctx, holdID, requestID)
}

func (p *Plugin) releaseOverHTTP(ctx context.Context, holdID, requestID string) (int, error) {
	path := strings.TrimRight(p.config.ReservePath, "/") + "/" + url.PathEscape(holdID) + "/release"
	// PostLLMHook releases after the caller has cancelled. post derives its
	// deadline from this parent, so a cancelled context fails the call before
	// the wallet API is reached and the ACTIVE hold stays reserved until TTL.
	// Drop the parent's cancel and deadline; post still applies timeout_ms.
	_, status, err := p.post(context.WithoutCancel(ctx), path, requestID, requestID+":release:"+holdID, struct{}{})
	return status, err
}

func (p *Plugin) post(parent context.Context, path, requestID, idempotencyKey string, payload any) ([]byte, int, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, fmt.Errorf("encode request: %w", err)
	}
	requestURL := p.baseURL.ResolveReference(&url.URL{Path: path})
	ctx, cancel := context.WithTimeout(parent, time.Duration(p.config.TimeoutMS)*time.Millisecond)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, 0, fmt.Errorf("build request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Idempotency-Key", idempotencyKey)
	// Preserve the exact Bifrost request ID so MPilot can correlate the hold
	// with the existing Kafka InferenceUsage event.
	request.Header.Set("X-Request-Id", requestID)
	for key, value := range p.config.AdditionalHeaders {
		request.Header.Set(key, value)
	}
	if p.config.Authorization != nil && strings.TrimSpace(p.config.Authorization.GetValue()) != "" {
		request.Header.Set("Authorization", p.config.Authorization.GetValue())
	}
	response, err := p.client.Do(request)
	if err != nil {
		return nil, 0, fmt.Errorf("request wallet hold API: %w", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		return nil, response.StatusCode, fmt.Errorf("read wallet hold API response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, response.StatusCode, fmt.Errorf("wallet hold API returned %d: %s", response.StatusCode, safeResponseMessage(responseBody))
	}
	return responseBody, response.StatusCode, nil
}

func safeResponseMessage(body []byte) string {
	message := strings.TrimSpace(string(body))
	if len(message) > 512 {
		message = message[:512]
	}
	return message
}

var _ schemas.LLMPlugin = (*Plugin)(nil)
