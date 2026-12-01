package main

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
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
