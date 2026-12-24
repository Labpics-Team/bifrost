package logstore

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/framework/queryscope"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func newExportTestStore(t testing.TB, pg bool) *RDBLogStore {
	t.Helper()
	ctx := context.Background()
	if !pg {
		s, err := newSqliteLogStore(ctx, &SQLiteConfig{Path: filepath.Join(t.TempDir(), "export.db")}, testLogger{})
		require.NoError(t, err)
		pool, err := s.db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { _ = pool.Close() })
		return s
	}
	dsn := os.Getenv("BIFROST_LOGEXPORT_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set BIFROST_LOGEXPORT_POSTGRES_DSN to an empty local PostgreSQL database")
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	// Avoid writing to a nonempty database supplied by mistake.
	require.False(t, db.Migrator().HasTable(&Log{}), "the export test requires an empty database")
	require.NoError(t, triggerMigrations(ctx, db, testLogger{}))
	return &RDBLogStore{db: db, logger: testLogger{}}
}

var exportStamp = time.Date(2026, 3, 5, 12, 0, 0, 0, time.UTC)

func exportFixtureRow(id string, cost float64) Log {
	team := "team-a"
	return Log{ID: id, Timestamp: exportStamp, CreatedAt: exportStamp, Object: "chat_completion",
		Provider: "openai", Model: "fixture", Status: "success", Cost: &cost, TeamID: &team}
}

func exportFixtureFilter() SearchFilters {
	from, to := exportStamp.Add(-time.Hour), exportStamp.Add(time.Hour)
	return SearchFilters{StartTime: &from, EndTime: &to, Providers: []string{"openai"}, Status: []string{"success"}}
}

func TestLogExportKeptSnapshotDuringRepricing(t *testing.T) {
	for _, pg := range []bool{false, true} {
		name := "sqlite"
		if pg {
			name = "postgres"
		}
		t.Run(name, func(t *testing.T) {
			s := newExportTestStore(t, pg)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			scoped := queryscope.WithQueryScope(ctx, func(db *gorm.DB) *gorm.DB { return db.Where("team_id = ?", "team-a") })
			scoped = context.WithValue(scoped, HiddenRequestTypesContextKey, []string{"embedding"})
			filters := exportFixtureFilter()
			records := []Log{exportFixtureRow("repriced", 100), exportFixtureRow("unchanged-paid", 80), exportFixtureRow("outside", 2)}
			for i := 0; i < 999; i++ {
				records = append(records, exportFixtureRow(fmt.Sprintf("prefix-%04d", i), 90))
			}
			for i := 0; i < 1000; i++ {
				records = append(records, exportFixtureRow(fmt.Sprintf("suffix-%04d", i), 3))
			}
			foreign, hidden, mismatched, expired := exportFixtureRow("other-team", 500), exportFixtureRow("hidden", 600), exportFixtureRow("other-provider", 700), exportFixtureRow("outside-time", 800)
			otherTeam := "team-b"
			foreign.TeamID, hidden.Object, mismatched.Provider, expired.Timestamp = &otherTeam, "embedding", "anthropic", exportStamp.Add(-2*time.Hour)
			records = append(records, foreign, hidden, mismatched, expired)
			require.NoError(t, s.db.WithContext(ctx).CreateInBatches(&records, 100).Error)
			reprice := func(price float64) error {
				return s.db.WithContext(ctx).Model(&Log{}).Where("id = ?", "repriced").UpdateColumn("cost", price).Error
			}

			page := PaginationOptions{Limit: 2000, SortBy: "cost", Order: "desc"}
			first, err := s.SearchLogs(scoped, filters, page)
			require.NoError(t, err)
			require.Len(t, first.Logs, 1000, "the table path still clamps to 1000")
			require.EqualValues(t, 2002, first.Stats.TotalRequests)
			require.Equal(t, "repriced", first.Logs[0].ID)
			require.NoError(t, reprice(1))
			tableNext := page
			tableNext.Offset = 1000
			next, err := s.SearchLogs(scoped, filters, tableNext)
			require.NoError(t, err)
			require.Len(t, next.Logs, 1000)
			require.EqualValues(t, 2002, next.Stats.TotalRequests)
			old := make(map[string]float64, page.Limit)
			for _, row := range append(first.Logs, next.Logs...) {
				old[row.ID] = *row.Cost
			}
			require.Len(t, old, page.Limit)
			require.NotContains(t, old, "unchanged-paid", "the old export loses a matching paid row with no duplicate or count mismatch")
			require.Equal(t, 100.0, old["repriced"])
			var oldTotal float64
			for _, cost := range old {
				oldTotal += cost
			}
			require.Equal(t, 93010.0, oldTotal)

			require.NoError(t, reprice(100))
			var actual []LogExportRow
			err = s.WalkLogExport(scoped, filters, page, func(row LogExportRow) error {
				actual = append(actual, row)
				if len(actual) == 1000 {
					return reprice(1)
				}
				return nil
			})
			require.NoError(t, err)
			require.Len(t, actual, 2000)
			require.Equal(t, "repriced", actual[0].ID)
			require.Equal(t, 100.0, *actual[0].Cost)
			require.Equal(t, "prefix-0998", actual[1].ID)
			require.Equal(t, "prefix-0000", actual[999].ID)
			require.Equal(t, "unchanged-paid", actual[1000].ID)
			require.Equal(t, 80.0, *actual[1000].Cost)
			require.Equal(t, "suffix-0001", actual[1999].ID)
			captured := make(map[string]bool, page.Limit)
			var snapshotTotal float64
			for _, row := range actual {
				require.False(t, captured[row.ID])
				captured[row.ID] = true
				snapshotTotal += *row.Cost
			}
			require.Equal(t, 93087.0, snapshotTotal)
			for _, excluded := range []string{"other-team", "hidden", "other-provider", "outside-time"} {
				require.NotContains(t, captured, excluded)
			}
			var live Log
			require.NoError(t, s.db.Where("id = ?", "repriced").First(&live).Error)
			require.Equal(t, 1.0, *live.Cost, "the write finished before the snapshot finished reading")
		})
	}
}

func TestLogExportProjectionKeepsAccountingWithoutPayloads(t *testing.T) {
	s := newExportTestStore(t, false)
	ctx := context.Background()
	row := exportFixtureRow("batch", 0)
	row.Cost = nil
	row.RawRequest, row.InputHistory, row.ContentSummary = "private request", "private input", "private preview"
	row.BatchDebug = `{"batch_id":"private batch ID","accounting":{"cost":0,"model_breakdowns":{"m":{"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16},"cost":0}}}}`
	teams := `["Group A","Group B"]`
	row.TeamNames = &teams
	require.NoError(t, s.db.Create(&row).Error)
	require.NoError(t, s.WalkLogExport(ctx, SearchFilters{}, PaginationOptions{Limit: 1}, func(result LogExportRow) error {
		got, err := sonic.ConfigStd.Marshal(result)
		require.NoError(t, err)
		require.Contains(t, string(got), `"team_names":["Group A","Group B"]`)
		require.Contains(t, string(got), `"accounting":{"cost":0,"model_breakdowns":{"m":{"usage":{"prompt_tokens":12,"completion_tokens":4,"total_tokens":16}}`)
		require.NotContains(t, string(got), "private")
		return nil
	}))
	require.NoError(t, s.db.Model(&Log{}).Where("id = ?", row.ID).UpdateColumn("batch_debug", strings.Repeat("x", (256<<10)+1)).Error)
	require.ErrorIs(t, s.WalkLogExport(ctx, SearchFilters{}, PaginationOptions{Limit: 1}, func(LogExportRow) error {
		t.Error("must not emit a row with truncated accounting")
		return nil
	}), ErrLogExportTooLarge)
}

func BenchmarkLogExport10000(b *testing.B) {
	s := newExportTestStore(b, false)
	ctx := context.Background()
	records := make([]Log, MaxLogExportRows)
	for i := range records {
		row := exportFixtureRow(fmt.Sprintf("export-%05d", i), 0.023)
		row.InputHistory = `[{"role":"user","content":"` + strings.Repeat("x", 192) + `"}]`
		row.ContentSummary = strings.Repeat("x", 192)
		row.PromptTokens, row.CompletionTokens, row.TotalTokens = 27, 10, 37
		records[i] = row
	}
	require.NoError(b, s.db.CreateInBatches(&records, 100).Error)
	filters := exportFixtureFilter()
	b.Run("table-pages", func(b *testing.B) {
		b.ReportAllocs()
		tot := 0
		for i := 0; i < b.N; i++ {
			tot = 0
			for from := 0; from < MaxLogExportRows; from += 1000 {
				res, err := s.SearchLogs(ctx, filters, PaginationOptions{Limit: 1000, Offset: from})
				require.NoError(b, err)
				require.Len(b, res.Logs, 1000)
				payload, err := sonic.ConfigStd.Marshal(res)
				require.NoError(b, err)
				tot += len(payload)
			}
		}
		b.ReportMetric(float64(tot), "wire_bytes/op")
	})
	b.Run("one-snapshot", func(b *testing.B) {
		b.ReportAllocs()
		n := 0
		for i := 0; i < b.N; i++ {
			buf := bytes.NewBuffer(make([]byte, 0, MaxLogExportRows*384))
			buf.WriteByte('[')
			count := 0
			err := s.WalkLogExport(ctx, filters, PaginationOptions{Limit: MaxLogExportRows}, func(row LogExportRow) error {
				p, err := sonic.ConfigStd.Marshal(row)
				if err != nil {
					return err
				}
				if count != 0 {
					buf.WriteByte(',')
				}
				buf.Write(p)
				count++
				return nil
			})
			require.NoError(b, err)
			require.Equal(b, MaxLogExportRows, count)
			buf.WriteByte(']')
			n = buf.Len()
		}
		b.ReportMetric(float64(n), "wire_bytes/op")
	})
}
