package handlers

import (
	"bytes"
	"errors"
	"strconv"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/valyala/fasthttp"
)

// Leave room beneath intermediaries' response limits. The buffer is not
// committed to HTTP until every row in the snapshot has encoded successfully.
const maxLogExportResponseBytes = 16 << 20

func (h *LoggingHandler) sendLogExport(ctx *fasthttp.RequestCtx, filters *logstore.SearchFilters, pagination *logstore.PaginationOptions) {
	if pagination.Offset != 0 || filters.RootsOnly || filters.GroupSessions {
		SendError(ctx, fasthttp.StatusBadRequest, "log export cannot be grouped or paginated")
		return
	}
	body := bytes.NewBuffer(make([]byte, 0, pagination.Limit*384))
	body.WriteByte('[')
	err := h.logManager.WalkLogExport(ctx, filters, pagination, func(row logstore.LogExportRow) error {
		p, err := sonic.ConfigStd.Marshal(row)
		if err != nil {
			return err
		}
		if body.Len()+len(p)+2 > maxLogExportResponseBytes {
			return logstore.ErrLogExportTooLarge
		}
		if body.Len() > 1 {
			body.WriteByte(',')
		}
		_, _ = body.Write(p)
		return nil
	})
	if err != nil {
		if errors.Is(err, logstore.ErrLogExportTooLarge) {
			SendError(ctx, fasthttp.StatusRequestEntityTooLarge, "Log export is too large. Narrow the filters or reduce the entry limit.")
			return
		}
		logger.Error("failed to export logs: %v", err)
		SendError(ctx, fasthttp.StatusInternalServerError, "Failed to export logs")
		return
	}
	body.WriteByte(']')
	ctx.SetContentType("application/json")
	ctx.Response.Header.Set("Cache-Control", "no-store")
	ctx.Response.SetBodyRaw(body.Bytes())
}

// The ordinary list limit is independent of the export-only limit.
func logRequestLimit(ctx *fasthttp.RequestCtx, exporting bool) (int, bool) {
	limit, maximum := 50, 1000
	if exporting {
		limit, maximum = logstore.MaxLogExportRows, logstore.MaxLogExportRows
	}
	raw := string(ctx.QueryArgs().Peek("limit"))
	if raw == "" {
		return limit, true
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		if exporting {
			SendError(ctx, fasthttp.StatusBadRequest, "limit must be an integer")
			return 0, false
		}
		return limit, true
	}
	if value <= 0 {
		SendError(ctx, fasthttp.StatusBadRequest, "limit must be greater than 0")
		return 0, false
	}
	if value > maximum {
		SendError(ctx, fasthttp.StatusBadRequest, "limit cannot exceed "+strconv.Itoa(maximum))
		return 0, false
	}
	return value, true
}
