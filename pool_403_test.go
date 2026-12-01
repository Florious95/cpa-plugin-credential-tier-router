package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"
)

const testTOS403 = `{"error":{"code":403,"status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}]}}`

func http403Event(id, body string) []byte {
	raw, _ := json.Marshal(usageEvent{Provider: "antigravity", AuthIndex: id, Failed: true, Failure: usageFailure{StatusCode: 403, Body: body}})
	return raw
}

func TestShared403GateUsesOriginalSnapshot(t *testing.T) {
	r, h := newPool429Fixture(t)
	ctx := context.Background()
	if err := r.handleUsage(ctx, http403Event("fixture-ag-00", "")); err != nil {
		t.Fatal(err)
	}
	pool429AssertAllPaused(t, r, h)
	before := maps.Clone(r.state.Pool429Before)
	if r.state.PoolLockReason != "403" || len(r.state.PendingRestPauses) != 0 || r.state.Quota["fixture-ag-00"].ManagedRest {
		t.Fatal("403 must use the same persistent latch, with no individual pause intent")
	}
	pool429Send(t, r)
	if !reflect.DeepEqual(before, r.state.Pool429Before) || r.state.PoolLockReason != "403" {
		t.Fatal("later 429 replaced a 403 snapshot or its first cause")
	}
	cfg := r.state.Settings
	cfg.PoolLock403Enabled = false
	if err := r.updateSettings(cfg); err != nil {
		t.Fatal(err)
	}
	pool429AssertAllPaused(t, r, h)
	reopened, err := r.store.load()
	if err != nil || reopened.Settings.PoolLock403Enabled || reopened.PoolLockReason != "403" {
		t.Fatalf("settings or reason not durable: %v", err)
	}
	if _, err := r.restorePool429(ctx); err != nil || r.poolLocked429() || r.state.PoolLockReason != "" {
		t.Fatalf("shared restore failed: %v", err)
	}
}

func TestPool403SettingsAPI(t *testing.T) {
	r, _ := newPool429Fixture(t)
	ctx := context.Background()
	if err := r.handleUsage(ctx, http403Event("fixture-ag-00", "")); err != nil {
		t.Fatal(err)
	}
	for _, variant := range []string{"false", "omitted", "null"} {
		var fields map[string]any
		raw, _ := json.Marshal(r.state.Settings)
		_ = json.Unmarshal(raw, &fields)
		fields["pool_lock_reason"] = "forged"
		switch variant {
		case "false":
			fields["pool_lock_403_enabled"] = false
		case "omitted":
			delete(fields, "pool_lock_403_enabled")
		case "null":
			fields["pool_lock_403_enabled"] = nil
		}
		raw, _ = json.Marshal(fields)
		wire, _ := json.Marshal(map[string]any{"Method": "PUT", "Path": "/plugins/credential-tier-router/settings", "Body": base64.StdEncoding.EncodeToString(raw)})
		resp, err := r.handleManagement(ctx, wire)
		if err != nil || resp.StatusCode != 200 || r.state.Settings.PoolLock403Enabled || !r.state.Settings.PoolLock429Enabled || !r.poolLocked429() || r.state.PoolLockReason != "403" {
			t.Fatalf("%s: setting changed the active lock, cause or 429 toggle: %v", variant, err)
		}
	}
}

func TestLegacyLockAndMissing403Setting(t *testing.T) {
	r, _ := newPool429Fixture(t)
	if err := os.WriteFile(r.store.path, []byte(`{"pool_locked_429":true,"pool_429_before":{},"settings":{"pool_lock_429_enabled":false}}`), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := r.store.load()
	if err != nil || !s.Settings.PoolLock403Enabled || s.Settings.PoolLock429Enabled || s.PoolLockReason != "429" || s.Pool429Before == nil || len(s.Pool429Before) != 0 {
		t.Fatalf("legacy migration lost settings or empty snapshot: %+v, %v", s, err)
	}
	if err := r.store.save(s); err != nil {
		t.Fatal(err)
	}
	if s, err := r.store.load(); err != nil || s.Pool429Before == nil {
		t.Fatal("empty snapshot was not retained")
	}
}

func TestTOSForbiddenOutranksLeaseAndPendingIntent(t *testing.T) {
	r, h := newPool429Fixture(t)
	ctx := context.Background()
	id := "fixture-ag-00"
	r.state.Settings.PoolLock403Enabled = false
	until := time.Now().Add(-time.Hour)
	q := r.state.Quota[id]
	q.RestUntil, q.ManagedRest, q.NeedsUnpause, q.PauseID = &until, true, true, "lease"
	r.state.Quota[id] = q
	r.state.PendingRestPauses = map[string]restPauseIntent{id: {PauseID: "lease", Until: until, At: until.Add(-time.Hour)}}
	if err := r.handleUsage(ctx, http403Event(id, testTOS403)); err != nil {
		t.Fatal(err)
	}
	if r.poolLocked429() || !h.files[id].Disabled || r.state.Quota[id].ManagedRest || len(r.state.PendingRestPauses) != 0 || r.state.TOSForbidden[id].IsZero() {
		t.Fatal("TOS must persist an individual terminal prohibition with 403 trigger off")
	}
	first := r.state.TOSForbidden[id]
	if err := r.handleUsage(ctx, http403Event(id, testTOS403)); err != nil || !r.state.TOSForbidden[id].Equal(first) {
		t.Fatal("duplicate TOS changed the original observation")
	}
	// Simulate an old matching file-side UUID after a restart. It has no rights.
	h.docs[id] = json.RawMessage(`{"type":"antigravity","disabled":true,"priority":-1,"cpa_pause_id":"lease"}`)
	r.state.Quota[id] = q
	r.state.PendingRestPauses[id] = restPauseIntent{PauseID: "lease", Until: until, At: until.Add(-time.Hour)}
	if err := r.scheduledInspection(ctx, false); err != nil || !h.files[id].Disabled || r.state.Quota[id].ManagedRest || len(r.state.PendingRestPauses) != 0 {
		t.Fatalf("inspection adopted a terminal TOS pause: %v", err)
	}
}

type lateTOSHost struct {
	*pool429FixtureHost
	id       string
	reads    int
	injectAt int
}

func (h *lateTOSHost) getAuth(ctx context.Context, id string) (authDocument, error) {
	if id == h.id {
		h.reads++
		if h.reads == h.injectAt {
			h.docs[id] = json.RawMessage(`{"type":"antigravity","disabled":true,"priority":-1,"disabled_reason":"TOS_VIOLATION"}`)
		}
	}
	return h.pool429FixtureHost.getAuth(ctx, id)
}

func TestRestoreBlocksTOSMarkedAfterPlanning(t *testing.T) {
	r, h := newPool429Fixture(t)
	ctx := context.Background()
	id := "fixture-ag-00"
	pool429Send(t, r)
	r.host = &lateTOSHost{pool429FixtureHost: h, id: id, injectAt: 3} // reapply, plan, write
	if _, err := r.restorePool429(ctx); err == nil || !r.poolLocked429() || !h.files[id].Disabled || r.state.TOSForbidden[id].IsZero() {
		t.Fatalf("late TOS allowed an enable or an unlock: %v", err)
	}
	if _, err := r.restorePool429(ctx); err != nil || r.poolLocked429() || !h.files[id].Disabled || h.files["fixture-ag-01"].Disabled {
		t.Fatalf("a fresh restore must skip TOS and restore eligible peers: %v", err)
	}
}

func TestNew403InvalidatesInProgressRestore(t *testing.T) {
	r, h := newPool429Fixture(t)
	ctx := context.Background()
	pool429Send(t, r)
	entered, resume := make(chan struct{}), make(chan struct{})
	h.onSave = func(disabled bool) {
		if !disabled {
			select {
			case <-entered:
			default:
				close(entered)
			}
			<-resume
		}
	}
	restoreResult, tripResult := make(chan error, 1), make(chan error, 1)
	go func() { _, err := r.restorePool429(ctx); restoreResult <- err }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(resume)
		t.Fatal("restore never started an enable operation")
	}
	go func() { tripResult <- r.handleUsage(ctx, http403Event("fixture-ag-01", testTOS403)) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		r.mu.Lock()
		pending := r.pool429Pending
		r.mu.Unlock()
		if pending || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(resume)
	if err := <-restoreResult; !errors.Is(err, errPool429Changed) {
		t.Fatalf("new 403 did not invalidate restore: %v", err)
	}
	if err := <-tripResult; err != nil {
		t.Fatal(err)
	}
	pool429AssertAllPaused(t, r, h)
	if r.state.TOSForbidden["fixture-ag-01"].IsZero() || r.state.PoolLockReason != "429" {
		t.Fatal("lost TOS event or original shared lock cause")
	}
}
