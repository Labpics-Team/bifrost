package logstore

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPostgresCostHistogramsMatchExactLogsWindow(t *testing.T) {
	_, db := setupPerfTestDB(t)
	ctx := context.Background()
	day := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	leftHour, middleHour, rightHour := day.Add(10*time.Hour), day.Add(16*time.Hour), day.Add(34*time.Hour)
	start, end := leftHour.Add(15*time.Minute), rightHour.Add(15*time.Minute)
	filters := SearchFilters{StartTime: &start, EndTime: &end}

	for _, zone := range []string{"UTC", "Asia/Kolkata"} {
		t.Run(zone, func(t *testing.T) {
			tx := db.Begin()
			require.NoError(t, tx.Error)
			defer tx.Rollback()
			require.NoError(t, tx.Exec("SELECT set_config('TimeZone', ?, true)", zone).Error)
			insert := func(at time.Time, cost float64) {
				t.Helper()
				require.NoError(t, tx.Exec(`
					INSERT INTO logs (id, timestamp, created_at, object_type, provider, model, project_id, status, cost)
					VALUES (?, ?, ?, 'chat_completion', 'openai', 'fixture-model', 'fixture-project', 'success', ?)
				`, uuid.NewString(), at, at, cost).Error)
			}
			insert(leftHour.Add(5*time.Minute), 4) // before the selected period
			insert(start, 1.25)                    // exactly on the inclusive left edge
			insert(middleHour, 6)
			insert(middleHour.Add(5*time.Minute), 2)
			insert(middleHour.Add(20*time.Minute), -3) // cannot reconstruct the positive subtotal from the hourly net
			insert(middleHour.Add(45*time.Minute), 7)  // two halves of one UTC hour
			insert(rightHour.Add(32*time.Minute), 8)   // after the selected period
			require.NoError(t, tx.Exec("REFRESH MATERIALIZED VIEW mv_logs_hourly").Error)
			insert(end, 1.5) // new completed row after refresh, at the inclusive right edge

			store := &RDBLogStore{db: tx}
			store.matViewsReady.Store(true)
			require.True(t, store.canUseMatView(filters))

			// This transaction pins the connection's timezone; the list's concurrent
			// pagination count belongs to a separate regression.
			rows, err := store.SearchLogs(ctx, filters, PaginationOptions{Limit: 50, SkipCount: true})
			require.NoError(t, err)
			require.Len(t, rows.Logs, 6)
			want := map[int64]float64{}
			for _, row := range rows.Logs {
				if row.Cost != nil && *row.Cost > 0 {
					want[row.Timestamp.Truncate(time.Hour).Unix()] += *row.Cost
				}
			}
			require.Equal(t, map[int64]float64{leftHour.Unix(): 1.25, middleHour.Unix(): 15, rightHour.Unix(): 1.5}, want)
			models, err := store.GetCostHistogram(ctx, filters, 3600)
			require.NoError(t, err)
			byModel := map[int64]float64{}
			for _, b := range models.Buckets {
				if b.TotalCost != 0 {
					require.Equal(t, b.TotalCost, b.ByModel["fixture-model"])
					byModel[b.Timestamp.Unix()] = b.TotalCost
				}
			}
			require.Equal(t, want, byModel, "visible cost buckets must match the selected positive rows")
			providers, err := store.GetProviderCostHistogram(ctx, filters, 3600)
			require.NoError(t, err)
			byProvider := map[int64]float64{}
			for _, b := range providers.Buckets {
				if b.TotalCost != 0 {
					require.Equal(t, b.TotalCost, b.ByProvider["openai"])
					byProvider[b.Timestamp.Unix()] = b.TotalCost
				}
			}
			require.Equal(t, want, byProvider)
			projects, err := store.GetDimensionCostHistogram(ctx, filters, 3600, DimensionProject)
			require.NoError(t, err)
			byProject := map[int64]float64{}
			for _, b := range projects.Buckets {
				if b.TotalCost != 0 {
					require.Equal(t, b.TotalCost, b.ByDimension["fixture-project"])
					byProject[b.Timestamp.Unix()] = b.TotalCost
				}
			}
			require.Equal(t, want, byProject)
		})
	}
}
