package kvstore

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestStoreCompareAndSwapVersionSurvivesABA(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if changed, err := store.CompareAndSwap("k", 0, "a", time.Hour); err != nil || !changed {
		t.Fatalf("initial bind: changed=%v err=%v", changed, err)
	}
	_, original, err := store.GetWithVersion("k")
	if err != nil || original == 0 {
		t.Fatalf("read version=%d err=%v", original, err)
	}
	for _, value := range []string{"b", "a"} {
		if err := store.SetWithTTL("k", value, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	_, rebound, _ := store.GetWithVersion("k")
	if rebound == original {
		t.Fatal("an equal value after a move reused the old version")
	}
	for _, value := range []any{"late", nil} {
		if changed, err := store.CompareAndSwap("k", original, value, time.Minute); err != nil || changed {
			t.Fatalf("stale update %v: changed=%v err=%v", value, changed, err)
		}
	}
	if changed, err := store.CompareAndSwap("k", rebound, "a", time.Minute); err != nil || !changed {
		t.Fatalf("refresh: changed=%v err=%v", changed, err)
	}
	_, refreshed, _ := store.GetWithVersion("k")
	if refreshed == rebound {
		t.Fatal("same-value refresh did not advance the version")
	}
	if changed, _ := store.CompareAndSwap("k", rebound, nil, 0); changed {
		t.Fatal("old failure deleted a refreshed value")
	}
	if changed, err := store.CompareAndSwap("k", refreshed, nil, 0); err != nil || !changed {
		t.Fatalf("delete: changed=%v err=%v", changed, err)
	}
	if changed, _ := store.CompareAndSwap("k", refreshed, "a", time.Hour); changed {
		t.Fatal("a deleted snapshot was resurrected")
	}
	if changed, err := store.CompareAndSwap("k", 0, "a", time.Hour); err != nil || !changed {
		t.Fatalf("rebind after delete: changed=%v err=%v", changed, err)
	}
	if changed, _ := store.CompareAndSwap("k", refreshed, nil, 0); changed {
		t.Fatal("old delete removed a new incarnation of the value")
	}
}

func TestStoreCompareAndSwapHonoursExpiryAndRemoteWrites(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	_ = store.SetWithTTL("k", "a", time.Hour)
	_, version, _ := store.GetWithVersion("k")
	store.mu.Lock()
	entry := store.data["k"]
	entry.expiresAt = time.Now().Add(-time.Second).UnixNano()
	store.data["k"] = entry
	store.mu.Unlock()
	if changed, _ := store.CompareAndSwap("k", version, "late", time.Hour); changed {
		t.Fatal("expired snapshot was refreshed")
	}
	if changed, err := store.CompareAndSwap("k", 0, "new", time.Hour); err != nil || !changed {
		t.Fatalf("expired key not available: changed=%v err=%v", changed, err)
	}
	_, version, _ = store.GetWithVersion("k")
	store.mu.RLock()
	remoteWrittenAt := store.data["k"].writtenAt + 1
	store.mu.RUnlock()
	if err := store.SetRemote("k", []byte(`"remote"`), remoteWrittenAt, 0); err != nil {
		t.Fatal(err)
	}
	if changed, _ := store.CompareAndSwap("k", version, nil, 0); changed {
		t.Fatal("local snapshot deleted a subsequent remote write")
	}
}

func TestStoreCompareAndSwapHasOneWinner(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	var version uint64
	for range 2 {
		results := make(chan bool, 32)
		var wg sync.WaitGroup
		for i := range cap(results) {
			wg.Add(1)
			go func(value int) {
				defer wg.Done()
				changed, err := store.CompareAndSwap("k", version, value, time.Hour)
				if err != nil {
					t.Error(err)
				}
				results <- changed
			}(i)
		}
		wg.Wait()
		close(results)
		winners := 0
		for changed := range results {
			if changed {
				winners++
			}
		}
		if winners != 1 {
			t.Fatalf("%d writers changed the same snapshot; want one", winners)
		}
		_, version, _ = store.GetWithVersion("k")
	}
}

type casDelegate struct {
	sets    int
	deletes int
}

func (d *casDelegate) OnSet(string, []byte, int64, int64) { d.sets++ }
func (d *casDelegate) OnDelete(string, int64)             { d.deletes++ }

func TestStoreCompareAndSwapReplicatesOnlyAcceptedChanges(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	delegate := &casDelegate{}
	store.SetDelegate(delegate)
	_, _ = store.CompareAndSwap("k", 0, "a", time.Hour)
	_, version, _ := store.GetWithVersion("k")
	store.mu.RLock()
	before := store.data["k"]
	store.mu.RUnlock()
	_, _ = store.CompareAndSwap("k", 0, "b", time.Minute)
	_, _ = store.CompareAndSwap("k", 0, nil, 0)
	store.mu.RLock()
	after := store.data["k"]
	store.mu.RUnlock()
	if after.version != before.version || after.expiresAt != before.expiresAt {
		t.Fatal("a rejected change altered version or expiry")
	}
	_, _ = store.CompareAndSwap("k", version, nil, 0)
	_, _ = store.CompareAndSwap("k", version, nil, 0)
	if delegate.sets != 1 || delegate.deletes != 1 {
		t.Fatalf("delegate received sets=%d deletes=%d; want one each", delegate.sets, delegate.deletes)
	}
}

func TestStoreSetGetDelete(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	if err := store.Set("k1", "v1"); err != nil {
		t.Fatalf("set failed: %v", err)
	}

	v, err := store.Get("k1")
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if v.(string) != "v1" {
		t.Fatalf("unexpected value: %v", v)
	}

	deleted, err := store.Delete("k1")
	if err != nil {
		t.Fatalf("delete failed: %v", err)
	}
	if !deleted {
		t.Fatal("expected key to be deleted")
	}

	if _, err := store.Get("k1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got: %v", err)
	}
}

func TestStoreTTLExpiration(t *testing.T) {
	store, err := New(Config{
		CleanupInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	if err := store.SetWithTTL("exp", "value", 25*time.Millisecond); err != nil {
		t.Fatalf("set with ttl failed: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	if _, err := store.Get("exp"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after expiry, got: %v", err)
	}
}

func TestStoreGetAndDelete(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	if err := store.Set("k", "v"); err != nil {
		t.Fatalf("set failed: %v", err)
	}

	v, err := store.GetAndDelete("k")
	if err != nil {
		t.Fatalf("get and delete failed: %v", err)
	}
	if v.(string) != "v" {
		t.Fatalf("unexpected value: %v", v)
	}

	if _, err := store.Get("k"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected missing key after get-and-delete, got: %v", err)
	}
}

func TestStoreClose(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	if err := store.Set("k", "v"); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on set, got: %v", err)
	}
	if _, err := store.Get("k"); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on get, got: %v", err)
	}
}
