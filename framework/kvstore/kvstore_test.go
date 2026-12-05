package kvstore

import (
	"errors"
	"testing"
	"time"
)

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

func TestStoreVersionedUpdatesFenceReplacedAndRemoteValues(t *testing.T) {
	for _, mutation := range []string{"replace", "recreate", "same value", "remote"} {
		t.Run(mutation, func(t *testing.T) {
			store, err := New(Config{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			if err := store.SetWithTTL("binding", "a", time.Hour); err != nil {
				t.Fatal(err)
			}
			value, version, err := store.GetWithVersion("binding")
			if err != nil || value != "a" || version == 0 {
				t.Fatalf("snapshot: %v %d %v", value, version, err)
			}
			want := "b"
			switch mutation {
			case "replace":
				err = store.SetWithTTL("binding", "b", time.Hour)
			case "recreate":
				_, err = store.Delete("binding")
				if err == nil {
					_, err = store.SetNXWithTTL("binding", "b", time.Hour)
				}
			case "same value":
				err = store.SetWithTTL("binding", "a", time.Hour)
				want = "a"
			case "remote":
				err = store.SetRemote("binding", []byte(`"b"`), time.Now().Add(time.Second).UnixNano(), time.Now().Add(time.Hour).UnixNano())
				want = `"b"`
			}
			if err != nil {
				t.Fatal(err)
			}
			if changed, err := store.CompareAndSwapWithTTL("binding", version, "old", time.Minute); err != nil || changed {
				t.Fatalf("stale swap: %v %v", changed, err)
			}
			if changed, err := store.CompareAndDelete("binding", version); err != nil || changed {
				t.Fatalf("stale delete: %v %v", changed, err)
			}
			got, current, err := store.GetWithVersion("binding")
			if raw, ok := got.([]byte); ok {
				got = string(raw)
			}
			if err != nil || got != want || current == version {
				t.Fatalf("current: %v %d %v", got, current, err)
			}
			if changed, err := store.CompareAndSwapWithTTL("binding", current, "served", time.Hour); err != nil || !changed {
				t.Fatalf("current swap: %v %v", changed, err)
			}
			_, current, _ = store.GetWithVersion("binding")
			if changed, err := store.CompareAndDelete("binding", current); err != nil || !changed {
				t.Fatalf("current delete: %v %v", changed, err)
			}
		})
	}
}

func TestStoreVersionedConcurrentWritersHaveOneWinner(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Set("binding", "initial"); err != nil {
		t.Fatal(err)
	}
	_, version, _ := store.GetWithVersion("binding")
	results := make(chan bool, 32)
	for i := 0; i < cap(results); i++ {
		go func(value int) {
			changed, err := store.CompareAndSwapWithTTL("binding", version, value, time.Hour)
			if err != nil {
				t.Error(err)
			}
			results <- changed
		}(i)
	}
	winners := 0
	for i := 0; i < cap(results); i++ {
		if <-results {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("concurrent replacements: %d winners", winners)
	}
}

func TestStoreVersionedUpdateCannotResurrectExpiredGeneration(t *testing.T) {
	store, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Set("binding", "initial"); err != nil {
		t.Fatal(err)
	}
	_, version, _ := store.GetWithVersion("binding")
	store.mu.Lock()
	entry := store.data["binding"]
	entry.expiresAt = time.Now().Add(-time.Second).UnixNano()
	store.data["binding"] = entry
	store.mu.Unlock()
	if changed, err := store.CompareAndSwapWithTTL("binding", version, "stale", time.Hour); err != nil || changed {
		t.Fatalf("expired swap: %v %v", changed, err)
	}
	if changed, err := store.CompareAndDelete("binding", version); err != nil || changed {
		t.Fatalf("expired delete: %v %v", changed, err)
	}
	if changed, err := store.CompareAndSwapWithTTL("binding", 0, "fresh", time.Hour); err != nil || !changed {
		t.Fatalf("fresh bind: %v %v", changed, err)
	}
	_, fresh, _ := store.GetWithVersion("binding")
	if fresh == version {
		t.Fatal("expired generation reused")
	}
}
