package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseUsageTargetsCSVAndLines(t *testing.T) {
	targets, err := parseUsageTargets(`
# comment
aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb:acct-a, cccccccc-1111-2222-3333-dddddddddddd:acct-b
eeeeeeee-1111-2222-3333-ffffffffffff acct-c
`)
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 3 {
		t.Fatalf("got %d targets, want 3", len(targets))
	}
	if targets[0].ServiceID != "aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb" || targets[0].BillingAccountRef != "acct-a" {
		t.Fatalf("target[0]=%+v", targets[0])
	}
	if targets[2].ServiceID != "eeeeeeee-1111-2222-3333-ffffffffffff" || targets[2].BillingAccountRef != "acct-c" {
		t.Fatalf("target[2]=%+v", targets[2])
	}
}

func TestResolveUsageTargetsPrefersFileOverSingle(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "targets.txt")
	if err := os.WriteFile(path, []byte("svc-1:acct-1\nsvc-2:acct-2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	targets, err := resolveUsageTargets("", path, "ignored", "ignored")
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || targets[1].BillingAccountRef != "acct-2" {
		t.Fatalf("got %+v", targets)
	}
}

func TestResolveUsageTargetsFallsBackToSingle(t *testing.T) {
	targets, err := resolveUsageTargets("", "", "svc-only", "acct-only")
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].ServiceID != "svc-only" {
		t.Fatalf("got %+v", targets)
	}
}

func TestUsagePayloadUsesTarget(t *testing.T) {
	raw := string(usagePayload("org-1", "txn-9", usageTarget{
		ServiceID:         "svc-x",
		BillingAccountRef: "acct-x",
	}))
	for _, part := range []string{`"serviceId":"svc-x"`, `"billingAccountRef":"acct-x"`, `"externalTransactionId":"txn-9"`} {
		if !strings.Contains(raw, part) {
			t.Fatalf("payload missing %s: %s", part, raw)
		}
	}
}
