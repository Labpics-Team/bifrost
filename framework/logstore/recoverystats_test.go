package logstore

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/maximhq/bifrost/framework/queryscope"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// The UI filters roots by their original provider. A retry through another
// provider still rescues that chain, but not a retry hidden by type or out of time.
func TestStatsCountsRecoveredChainsOnceWithinVisibilityAndWindow(t *testing.T) {
	store := newTestSQLiteStore(t)
	ctx := context.Background()
	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	ctx = context.WithValue(ctx, HiddenRequestTypesContextKey, []string{"embedding"})
	ctx = queryscope.WithQueryScope(ctx, func(q *gorm.DB) *gorm.DB { return q.Where("virtual_key_id = ?", "allowed") })
	key := "allowed"
	filters := SearchFilters{StartTime: &start, EndTime: &end, Providers: []string{"original"}}
	for _, root := range []struct{ id, status string }{
		{"direct", "success"}, {"recovered", "error"}, {"hidden", "error"}, {"late", "error"}, {"pending", "processing"}, {"no-retry", "cancelled"},
	} {
		require.NoError(t, store.Create(ctx, &Log{ID: root.id, Object: "responses", Status: root.status, Provider: "original", VirtualKeyID: &key, Timestamp: start}))
	}
	other := "another-key"
	require.NoError(t, store.Create(ctx, &Log{ID: "outside", Object: "responses", Status: "success",
		Provider: "original", VirtualKeyID: &other, Timestamp: start}))
	for i, child := range []struct {
		root, object string
		at           time.Time
		key          *string
	}{
		{"recovered", "responses", start, &key}, {"recovered", "responses", end, &key}, {"direct", "responses", start, &key},
		{"hidden", "embedding", start, &key}, {"late", "responses", end.Add(time.Nanosecond), &key},
		{"pending", "responses", start, &key}, {"outside", "responses", start, &key},
	} {
		require.NoError(t, store.Create(ctx, &Log{ID: fmt.Sprintf("child-%d", i), ParentRequestID: &child.root, FallbackIndex: 1,
			Object: child.object, Status: "success", Provider: "backup", Timestamp: child.at, VirtualKeyID: child.key}))
	}
	stats, err := store.GetStats(ctx, filters)
	require.NoError(t, err)
	require.EqualValues(t, 6, stats.TotalRequests) // in-flight is in traffic, not the finished-chain denominator
	require.EqualValues(t, 5, stats.UserFacingTotalRequests)
	require.InDelta(t, 100.0/5, stats.SuccessRate, 1e-10)
	require.InDelta(t, 200.0/5, stats.UserFacingSuccessRate, 1e-10)

	// A caller scope may join a root more than once. Attempts still count rows;
	// the user-facing result must count that chain only once.
	withDuplicateRoot := queryscope.WithQueryScope(ctx, func(q *gorm.DB) *gorm.DB {
		return q.Where("virtual_key_id = ?", key).Joins(`
			JOIN (SELECT NULL AS only_root UNION ALL SELECT ?) membership
			ON membership.only_root IS NULL OR membership.only_root = logs.id
		`, "recovered")
	})
	stats, err = store.GetStats(withDuplicateRoot, filters)
	require.NoError(t, err)
	require.EqualValues(t, 7, stats.TotalRequests)
	require.InDelta(t, 100.0/6, stats.SuccessRate, 1e-10)
	require.EqualValues(t, 5, stats.UserFacingTotalRequests)
	require.InDelta(t, 200.0/5, stats.UserFacingSuccessRate, 1e-10)

	// A filter matching only retry rows must not expose their unselected roots.
	filters.Providers = []string{"backup"}
	stats, err = store.GetStats(ctx, filters)
	require.NoError(t, err)
	require.Zero(t, stats.UserFacingTotalRequests)
	require.Zero(t, stats.UserFacingSuccessRate)

	filters.ParentRequestID = "recovered"
	stats, err = store.GetStats(ctx, filters)
	require.NoError(t, err)
	require.Zero(t, stats.UserFacingTotalRequests)
	require.Equal(t, 100.0, stats.UserFacingSuccessRate)
}

// Empty and single-sample buckets cannot inherit samples from a previous
// bucket, including overhead samples absent in the following bucket.
func TestSQLiteLatencyWindowKeepsEachBucketsOwnSamples(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	end := start.Add(2 * time.Minute)
	for i, r := range []struct {
		ms       float64
		overhead *float64
		at       time.Duration
	}{
		{30, f64PtrP(2), 0}, {10, f64PtrP(8), 0}, {7, nil, 2 * time.Minute},
	} {
		require.NoError(t, store.Create(ctx, &Log{ID: fmt.Sprint(i), Timestamp: start.Add(r.at), Object: "responses", Provider: "p", Model: "m",
			Status: "success", Latency: f64PtrP(r.ms), OverheadLatency: r.overhead}))
	}
	h, err := store.GetLatencyHistogram(ctx, SearchFilters{StartTime: &start, EndTime: &end}, 60)
	require.NoError(t, err)
	require.Len(t, h.Buckets, 3)
	first := h.Buckets[0]
	require.EqualValues(t, 2, first.TotalRequests)
	require.Equal(t, 20.0, first.AvgLatency)
	require.InDelta(t, 28, first.P90Latency, 1e-10)
	require.InDelta(t, 29, first.P95Latency, 1e-10)
	require.InDelta(t, 29.8, first.P99Latency, 1e-10)
	require.InDelta(t, 7.94, first.P99Overhead, 1e-10)
	require.Equal(t, LatencyHistogramBucket{Timestamp: start.Add(time.Minute)}, h.Buckets[1])
	require.Equal(t, LatencyHistogramBucket{Timestamp: end, TotalRequests: 1, AvgLatency: 7, P90Latency: 7, P95Latency: 7, P99Latency: 7}, h.Buckets[2])
}

func TestSQLiteLatencyHistogramSkipsInvalidTimeButKeepsUnixEpoch(t *testing.T) {
	ctx := context.Background()
	store := newTestSQLiteStore(t)
	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })
	start := time.Date(2026, 1, 2, 23, 58, 0, 0, time.UTC)
	end := start.Add(3 * time.Minute)
	epoch := time.Unix(0, 0).UTC()
	for _, row := range []struct {
		id      string
		at      time.Time
		latency float64
	}{
		{"valid", start.Add(90 * time.Second), 40},
		{"historical", start.Add(100 * time.Second), 987},
		{"epoch", epoch.Add(10 * time.Second), 6},
	} {
		require.NoError(t, store.Create(ctx, &Log{
			ID: row.id, Timestamp: row.at, Object: "responses", Provider: "p", Model: "m",
			Status: "success", Latency: f64PtrP(row.latency),
		}))
	}
	// SQLite accepts this as text, and the historical timestamp migration
	// skips already ISO-shaped values ending in Z.
	require.NoError(t, store.db.Exec("UPDATE logs SET timestamp = ? WHERE id = ?", "2026-01-02T23:60:00.000Z", "historical").Error)

	valid := LatencyHistogramBucket{Timestamp: start.Add(time.Minute), AvgLatency: 40, P90Latency: 40, P95Latency: 40, P99Latency: 40, TotalRequests: 1}
	bounded, err := store.GetLatencyHistogram(ctx, SearchFilters{StartTime: &start, EndTime: &end}, 60)
	require.NoError(t, err)
	require.Equal(t, []LatencyHistogramBucket{
		{Timestamp: start}, valid, {Timestamp: start.Add(2 * time.Minute)}, {Timestamp: end},
	}, bounded.Buckets)

	unbounded, err := store.GetLatencyHistogram(ctx, SearchFilters{}, 60)
	require.NoError(t, err)
	require.Equal(t, []LatencyHistogramBucket{
		{Timestamp: epoch, AvgLatency: 6, P90Latency: 6, P95Latency: 6, P99Latency: 6, TotalRequests: 1},
		valid,
	}, unbounded.Buckets)
}
