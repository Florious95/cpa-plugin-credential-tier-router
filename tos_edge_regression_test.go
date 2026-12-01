package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"
)

func TestTOSDetailsCannotBeShadowedByDuplicates(t *testing.T) {
	const entry = `{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION"}`
	for name, body := range map[string]string{
		"details":         `{"error":{"details":[` + entry + `,` + entry + `]}}`,
		"duplicate-key":   `{"error":{"details":[` + entry + `],"details":[]},"error":{"details":[]}}`,
		"repeated-reason": `{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"TOS_VIOLATION","reason":"OTHER"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			r, h := newPool429Fixture(t)
			r.state.Settings.PoolLock403Enabled = false
			id := "fixture-ag-00"
			if err := r.handleUsage(context.Background(), http403Event(id, body)); err != nil {
				t.Fatal(err)
			}
			if err := r.scheduledInspection(context.Background(), false); err != nil || !h.files[id].Disabled || r.state.Quota[id].ManagedRest || r.state.TOSForbidden[id].IsZero() || r.poolLocked429() {
				t.Fatalf("structured TOS treated as resumable 403: %v", err)
			}
		})
	}
	for _, body := range []string{`{"message":"TOS_VIOLATION"}`, `{"details":[{"@type":"type.googleapis.com/google.rpc.Other","reason":"TOS_VIOLATION"}]}`} {
		if isGoogleTOSViolation(body) {
			t.Fatalf("untyped text is not a structured TOS detail: %s", body)
		}
	}
	const quota = `{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED"}`
	if isGoogleQuotaExhausted(`{"error":{"details":[` + quota + `,` + quota + `]}}`) {
		t.Fatal("duplicate quota declarations must not gain the 16h exemption")
	}
}

func seedExpiredIntent(r *runtime, h *pool429FixtureHost, id, extras string) {
	past := time.Now().Add(-time.Hour)
	q, f := r.state.Quota[id], h.files[id]
	q.RestUntil, q.ManagedRest, q.NeedsUnpause, q.PauseID = &past, true, true, "old-id"
	r.state.Quota[id] = q
	r.state.PendingRestPauses = map[string]restPauseIntent{id: {PauseID: "old-id", Until: past, At: past.Add(-time.Hour)}}
	f.Disabled, f.Priority = true, -1
	h.files[id] = f
	h.docs[id] = json.RawMessage(`{"type":"antigravity","disabled":true,"priority":-1,"cpa_pause_id":"old-id","cpa_pause_restored":false` + extras + `}`)
}

func TestNativeTOSStatusMessageVeto(t *testing.T) {
	ctx := context.Background()
	id := "fixture-ag-00"
	t.Run("runtime-only restore", func(t *testing.T) {
		r, h := newPool429Fixture(t)
		pool429Send(t, r)
		f := h.files[id]
		f.StatusMessage = " ToS_ViOlAtIoN "
		h.files[id] = f
		if _, err := r.restorePool429(ctx); err != nil || r.poolLocked429() || !h.files[id].Disabled || h.files["fixture-ag-01"].Disabled || r.state.TOSForbidden[id].IsZero() {
			t.Fatalf("restore did not distinguish runtime terminal TOS and its healthy peer: %v", err)
		}
	})
	for _, disk := range []bool{false, true} {
		name := "runtime-only intent"
		if disk {
			name = "disk-only intent"
		}
		t.Run(name, func(t *testing.T) {
			r, h := newPool429Fixture(t)
			extra := ""
			if disk {
				extra = `,"status_message":"ToS_ViOlAtIoN"`
			} else {
				f := h.files[id]
				f.StatusMessage = "ToS_ViOlAtIoN"
				h.files[id] = f
			}
			seedExpiredIntent(r, h, id, extra)
			if adopted, err := r.recoverRestPauseIntent(ctx, id); err != nil || adopted || r.state.Quota[id].NeedsUnpause || len(r.state.PendingRestPauses) != 0 {
				t.Fatalf("native TOS did not veto pending adoption: %v", err)
			}
			if err := r.scheduledInspection(ctx, false); err != nil || !h.files[id].Disabled || r.state.TOSForbidden[id].IsZero() {
				t.Fatalf("inspection enabled native TOS: %v", err)
			}
		})
	}
}

func TestPoolTripRejectsUnindexedAGBeforeProjection(t *testing.T) {
	for _, status := range []string{"403", "429"} {
		t.Run(status, func(t *testing.T) {
			r, h := newPool429Fixture(t)
			id := "fixture-ag-00"
			original := append([]byte(nil), h.docs[id]...)
			h.files["unready"] = authFile{Name: "unready.json", Provider: "antigravity"}
			wire := []byte(`{"Provider":"antigravity","AuthIndex":"fixture-ag-00","Failed":true,"Failure":{"StatusCode":` + status + `}}`)
			if err := r.handleUsage(context.Background(), wire); err == nil || r.state.Pool429Before != nil || !r.poolLocked429() || !bytes.Equal(original, h.docs[id]) {
				t.Fatalf("incomplete file list captured or projected the wrong baseline: %v", err)
			}
			if s, err := r.store.load(); err != nil || !s.PoolLocked429 || s.Pool429Before != nil {
				t.Fatalf("durable retry state lost nil snapshot or lock: %v", err)
			}
			delete(h.files, "unready")
			if err := r.enforcePoolLock429(context.Background()); err != nil || !h.files[id].Disabled || r.state.Pool429Before[id].Disabled {
				t.Fatalf("complete inventory did not capture the original flags: %v", err)
			}
		})
	}
}

func TestTOSLedgerFailureStillInvalidatesNativePause(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "off"
		if enabled {
			name = "on"
		}
		t.Run(name, func(t *testing.T) {
			r, h := newPool429Fixture(t)
			id := "fixture-ag-00"
			r.state.Settings.PoolLock403Enabled = enabled
			seedExpiredIntent(r, h, id, "")
			oldStore := r.store
			if err := oldStore.save(r.state); err != nil {
				t.Fatal(err)
			}
			r.store.path = t.TempDir() // An atomic rename cannot replace this directory.
			if err := r.handleUsage(context.Background(), http403Event(id, testTOS403)); err == nil || r.poolLocked429() != enabled {
				t.Fatalf("storage error masked or wrong lock behavior: %v", err)
			}
			var root map[string]any
			if json.Unmarshal(h.docs[id], &root) != nil || root["disabled"] != true || root["disabled_reason"] != "TOS_VIOLATION" || root["cpa_pause_id"] != nil || root["cpa_pause_restored"] != nil {
				t.Fatalf("failed to revoke ownership on the host: %v", root)
			}
			s, err := oldStore.load()
			if err != nil || len(s.PendingRestPauses) != 1 {
				t.Fatalf("fixture lost its old on-disk pause lease: %v", err)
			}
			restarted := &runtime{host: h, store: oldStore, state: s}
			if err := restarted.scheduledInspection(context.Background(), false); err != nil || !h.files[id].Disabled || restarted.state.Quota[id].NeedsUnpause || len(restarted.state.PendingRestPauses) != 0 {
				t.Fatalf("old state recovered a TOS credential after restart: %v", err)
			}
		})
	}
}

func TestTrulyEmptyAGInventoryCanCaptureEmptySnapshot(t *testing.T) {
	r, h := newPool429Fixture(t)
	for i := range h.files {
		if h.files[i].Provider == "antigravity" {
			delete(h.files, i)
			delete(h.docs, i)
		}
	}
	if err := r.handleUsage(context.Background(), http403Event("", "")); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(r.store.path)
	if err != nil || !bytes.Contains(b, []byte(`"pool_429_before": {}`)) {
		t.Fatalf("an actually empty inventory lost its captured snapshot: %v", err)
	}
}
