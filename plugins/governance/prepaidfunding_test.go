package governance

import (
	"context"
	"testing"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResolvePrepaidFundingPicksTheWalletRatingDebits(t *testing.T) {
	const tenantID = "tenant-1"
	logger := NewMockLogger()
	store, err := NewLocalGovernanceStore(context.Background(), logger, nil, &configstore.GovernanceConfig{}, nil)
	require.NoError(t, err)

	active, approved, serviceID := true, approvedWalletStatusID, "service-1"
	account := func(id, orgID string, prepaid bool) configstoreTables.TableAccount {
		return configstoreTables.TableAccount{ID: id, CustomerOrganizationID: &orgID, IsPrepaid: prepaid}
	}
	wallet := func(id, accountID string, service *string) configstoreTables.TableWallet {
		return configstoreTables.TableWallet{ID: id, AccountID: &accountID, ServiceID: service, IsActive: &active, ApprovalStatus: &approved}
	}
	store.applyGovernanceRefreshDelta(context.Background(), &configstore.GovernanceRefreshDelta{
		Providers: []configstoreTables.TableProvider{{ID: "provider-1", Name: "openai"}},
		Accounts: []configstoreTables.TableAccount{
			account("account-a", "org-a", true), account("account-b", "org-b", true),
			account("account-post", "org-post", false), account("account-empty", "org-empty", true),
		},
		Wallets: []configstoreTables.TableWallet{
			wallet("a-3", "account-a", nil), wallet("a-2", "account-a", nil), wallet("a-4", "account-a", nil),
			wallet("a-service", "account-a", &serviceID), wallet("b-1", "account-b", nil),
			wallet("post-1", "account-post", nil),
		},
		ConfigModels: []configstoreTables.TableModel{
			{ID: "m1", ProviderID: "provider-1", ProviderName: "openai", Name: "with-service", ServiceID: &serviceID},
		},
	})
	plugin, err := InitFromStore(context.Background(), &Config{IsVkMandatory: boolPtr(false)}, logger, store, nil, nil, nil, nil)
	require.NoError(t, err)
	plugin.tenantComponents.Store(tenantID, &tenantGovernanceComponents{store: store})
	ctx := context.WithValue(context.Background(), schemas.BifrostContextKeyTenantID, tenantID)

	tests := []struct {
		name, orgID, model, wantAccount, wantWallet string
		wantPrepaid, wantError                      bool
	}{
		{name: "service wallet", orgID: "org-a", model: "with-service", wantAccount: "account-a", wantWallet: "a-service", wantPrepaid: true},
		{name: "lowest wallet id without a service", orgID: "org-a", model: "other", wantAccount: "account-a", wantWallet: "a-2", wantPrepaid: true},
		{name: "other account of the same tenant", orgID: "org-b", model: "with-service", wantAccount: "account-b", wantWallet: "b-1", wantPrepaid: true},
		{name: "postpaid", orgID: "org-post", model: "with-service"},
		{name: "prepaid without a wallet", orgID: "org-empty", model: "other", wantError: true},
		{name: "unknown organization", orgID: "org-none", model: "other", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			accountID, walletID, prepaid, err := plugin.ResolvePrepaidFunding(ctx, tt.orgID, "openai", tt.model)
			assert.Equal(t, tt.wantError, err != nil, "error: %v", err)
			assert.Equal(t, tt.wantPrepaid, prepaid)
			assert.Equal(t, tt.wantAccount, accountID)
			assert.Equal(t, tt.wantWallet, walletID)
		})
	}
}
