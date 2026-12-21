package handlers

import (
	"context"
	"testing"

	"github.com/fasthttp/router"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/plugins/logging"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

type exportLogManager struct {
	logging.LogManager
	walk func(context.Context, *logstore.SearchFilters, *logstore.PaginationOptions, func(logstore.LogExportRow) error) error
}

func (m exportLogManager) WalkLogExport(ctx context.Context, filters *logstore.SearchFilters, page *logstore.PaginationOptions, emit func(logstore.LogExportRow) error) error {
	return m.walk(ctx, filters, page, emit)
}

func TestLogExportUsesTheLogRouteAndCommitsOnlyCompleteSnapshots(t *testing.T) {
	calls := 0
	fail := false
	m := exportLogManager{walk: func(_ context.Context, f *logstore.SearchFilters, p *logstore.PaginationOptions, emit func(logstore.LogExportRow) error) error {
		calls++
		require.Equal(t, []string{"a", "b"}, f.TeamIDs)
		require.Equal(t, []string{"openai"}, f.Providers)
		require.Equal(t, "success", f.Status[0])
		require.NotNil(t, f.StartTime)
		require.NotNil(t, f.EndTime)
		require.Equal(t, logstore.MaxLogExportRows, p.Limit)
		require.Equal(t, "cost", p.SortBy)
		require.Equal(t, "desc", p.Order)
		require.NoError(t, emit(logstore.LogExportRow{ID: "priced-row"}))
		if fail {
			return logstore.ErrLogExportTooLarge
		}
		return nil
	}}
	h := &LoggingHandler{logManager: m}
	r := router.New()
	h.RegisterRoutes(r)
	call := func(query string) *fasthttp.RequestCtx {
		ctx := &fasthttp.RequestCtx{}
		ctx.Request.Header.SetMethod("GET")
		ctx.Request.SetRequestURI("/api/logs?" + query)
		r.Handler(ctx)
		return ctx
	}
	require.Equal(t, fasthttp.StatusBadRequest, call("limit=10000").Response.StatusCode())
	require.Equal(t, fasthttp.StatusBadRequest, call("export=csv&limit=10001").Response.StatusCode())
	require.Equal(t, fasthttp.StatusBadRequest, call("export=csv&group_sessions=true").Response.StatusCode())
	require.Equal(t, fasthttp.StatusBadRequest, call("export=csv&offset=1").Response.StatusCode())
	require.Zero(t, calls)
	query := "export=csv&limit=10000&team_ids=a,b&providers=openai&status=success&sort_by=cost&order=desc&start_time=2026-03-05T00:00:00Z&end_time=2026-03-06T00:00:00Z"
	ctx := call(query)
	require.Equal(t, fasthttp.StatusOK, ctx.Response.StatusCode())
	require.Equal(t, "no-store", string(ctx.Response.Header.Peek("Cache-Control")))
	require.Contains(t, string(ctx.Response.Body()), "priced-row")
	fail = true
	ctx = call(query)
	require.Equal(t, fasthttp.StatusRequestEntityTooLarge, ctx.Response.StatusCode())
	require.NotContains(t, string(ctx.Response.Body()), "priced-row")
	require.Equal(t, 2, calls)
}
