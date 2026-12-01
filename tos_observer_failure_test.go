package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"
)

func TestObservedNativeTOSPermanentlyRevokesOldLease(t *testing.T) {
	for _, path := range []string{"inspection", "pending", "restore", "cleanup"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			r, h := newPool429Fixture(t)
			id := "fixture-ag-00"
			if path == "restore" {
				pool429Send(t, r)
			}
			seedExpiredIntent(r, h, id, `,"preserved":"keep"`)
			if path != "pending" {
				r.state.PendingRestPauses = nil
			}
			f := h.files[id]
			f.StatusMessage = "ToS_ViOlAtIoN"
			h.files[id] = f // Native runtime observation only; the disk document still has the old UUID.
			oldStore := r.store
			if err := oldStore.save(r.state); err != nil {
				t.Fatal(err)
			}
			r.store.path = t.TempDir() // Force atomic rename failure without destroying the stale state fixture.
			var err error
			switch path {
			case "restore":
				_, err = r.restorePool429(ctx)
			case "cleanup":
				r.commitMu.Lock()
				err = r.clearRestoredPauseIDs(ctx, map[string]string{id: "old-id"})
				r.commitMu.Unlock()
			default:
				err = r.scheduledInspection(ctx, false)
			}
			var rename *os.LinkError
			if !errors.Is(err, errTOSProtection) || !errors.As(err, &rename) || rename.Op != "rename" {
				t.Fatalf("terminal protection did not return ledger failure: %v", err)
			}
			var root map[string]any
			if err := json.Unmarshal(h.docs[id], &root); err != nil || root["disabled"] != true || root["disabled_reason"] != "TOS_VIOLATION" || root["cpa_pause_id"] != nil || root["cpa_pause_restored"] != nil || root["preserved"] != "keep" {
				t.Fatalf("native terminal state was not persisted safely: %v, %v", root, err)
			}
			f = h.files[id]
			f.StatusMessage = "" // The runtime flag is generally lost during restart.
			h.files[id] = f
			stale, err := oldStore.load()
			if err != nil || !stale.TOSForbidden[id].IsZero() || stale.Quota[id].PauseID != "old-id" || !stale.Quota[id].NeedsUnpause {
				t.Fatalf("restart fixture is not the old usable lease: %v", err)
			}
			restarted := &runtime{host: h, store: oldStore, state: stale}
			if path == "restore" {
				_, err = restarted.restorePool429(ctx)
				if restarted.poolLocked429() || h.files["fixture-ag-01"].Disabled {
					t.Fatal("healthy peers failed to restore")
				}
			} else {
				err = restarted.scheduledInspection(ctx, false)
			}
			if err != nil || !h.files[id].Disabled || restarted.state.Quota[id].NeedsUnpause || len(restarted.state.PendingRestPauses) != 0 {
				t.Fatalf("old lease was restored after restart: %v", err)
			}
		})
	}
}

func TestObservedAlreadyNativeTOSPreservesHostBytes(t *testing.T) {
	for _, path := range []string{"phase2", "ttl", "pending", "cleanup"} {
		t.Run(path, func(t *testing.T) {
			ctx := context.Background()
			r, h := newPool429Fixture(t)
			id := "fixture-ag-00"
			seedExpiredIntent(r, h, id, `,"disabled_reason":"TOS_VIOLATION","preserved":"keep"`)
			if path != "pending" {
				r.state.PendingRestPauses = nil
			}
			if path == "phase2" {
				future := time.Now().Add(time.Hour)
				q := r.state.Quota[id]
				q.RestUntil = &future
				r.state.Quota[id] = q
			}
			before := append([]byte(nil), h.docs[id]...)
			writes := 0
			h.onSave = func(bool) { writes++ }
			var err error
			if path == "cleanup" {
				r.commitMu.Lock()
				err = r.clearRestoredPauseIDs(ctx, map[string]string{id: "old-id"})
				r.commitMu.Unlock()
			} else {
				err = r.scheduledInspection(ctx, false)
			}
			if err != nil || writes != 0 || !bytes.Equal(before, h.docs[id]) {
				t.Fatalf("already terminal host file was changed: writes=%d error=%v", writes, err)
			}
			stored, err := r.store.load()
			q := stored.Quota[id]
			if err != nil || stored.TOSForbidden[id].IsZero() || q.ManagedRest || q.NeedsUnpause || q.PauseID != "" || q.RestUntil != nil || len(stored.PendingRestPauses) != 0 {
				t.Fatalf("already terminal file kept ledger rights: %+v, %v", q, err)
			}
		})
	}
}

func TestRepeatedTOSEventPreservesAlreadyNativeFileWith403LockOff(t *testing.T) {
	r, h := newPool429Fixture(t)
	r.state.Settings.PoolLock403Enabled = false
	id := "fixture-ag-00"
	seedExpiredIntent(r, h, id, `,"disabled_reason":"TOS_VIOLATION","preserved":"keep"`)
	before := append([]byte(nil), h.docs[id]...)
	writes := 0
	h.onSave = func(bool) { writes++ }
	for range 2 {
		if err := r.handleUsage(context.Background(), http403Event(id, testTOS403)); err != nil {
			t.Fatal(err)
		}
	}
	if writes != 0 || !bytes.Equal(before, h.docs[id]) || !h.files[id].Disabled || r.poolLocked429() {
		t.Fatalf("repeated TOS rewrote a native terminal credential or latched the pool: writes=%d", writes)
	}
	stored, err := r.store.load()
	q := stored.Quota[id]
	if err != nil || stored.TOSForbidden[id].IsZero() || q.ManagedRest || q.NeedsUnpause || q.PauseID != "" || len(stored.PendingRestPauses) != 0 {
		t.Fatalf("repeated TOS left an original ledger lease: %+v, %v", q, err)
	}
}

func TestObservedNativeTOSProjectsEvenWithHealthyState(t *testing.T) {
	r, h := newPool429Fixture(t)
	id := "fixture-ag-00"
	seedExpiredIntent(r, h, id, "")
	f := h.files[id]
	f.StatusMessage = "tos_violation"
	h.files[id] = f
	if err := r.scheduledInspection(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	_ = json.Unmarshal(h.docs[id], &root)
	if root["disabled_reason"] != "TOS_VIOLATION" || root["cpa_pause_id"] != nil || r.state.TOSForbidden[id].IsZero() {
		t.Fatal("healthy ledger did not also persist the native terminal marker")
	}
}
