package logstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const MaxLogExportRows = 10_000

var ErrLogExportTooLarge = errors.New("log export is too large")

// LogExportRow is the input to the dashboard's CSV formatter. Message bodies,
// previews, arbitrary metadata and raw provider payloads are not part of it.
type LogExportRow struct {
	ID                 string        `json:"id"`
	Timestamp          time.Time     `json:"timestamp"`
	Status             string        `json:"status"`
	Object             string        `json:"object"`
	Provider           string        `json:"provider"`
	Model              string        `json:"model"`
	CanonicalModelName *string       `json:"canonical_model_name,omitempty"`
	App                *string       `json:"app,omitempty"`
	UserAgent          *string       `json:"user_agent,omitempty"`
	Latency            *float64      `json:"latency,omitempty"`
	UpstreamLatency    *float64      `json:"upstream_latency,omitempty"`
	OverheadLatency    *float64      `json:"overhead_latency,omitempty"`
	Cost               *float64      `json:"cost,omitempty"`
	SessionID          *string       `json:"session_id,omitempty"`
	ServiceTier        *string       `json:"service_tier,omitempty"`
	VirtualKeyID       *string       `json:"virtual_key_id,omitempty"`
	VirtualKeyName     *string       `json:"virtual_key_name,omitempty"`
	RoutingRuleID      *string       `json:"routing_rule_id,omitempty"`
	RoutingRuleName    *string       `json:"routing_rule_name,omitempty"`
	TeamID             *string       `json:"team_id,omitempty"`
	TeamName           *string       `json:"team_name,omitempty"`
	TeamIDs            []string      `json:"team_ids,omitempty"`
	TeamNames          []string      `json:"team_names,omitempty"`
	CustomerID         *string       `json:"customer_id,omitempty"`
	CustomerName       *string       `json:"customer_name,omitempty"`
	CustomerIDs        []string      `json:"customer_ids,omitempty"`
	CustomerNames      []string      `json:"customer_names,omitempty"`
	UserID             *string       `json:"user_id,omitempty"`
	UserName           *string       `json:"user_name,omitempty"`
	BusinessUnitID     *string       `json:"business_unit_id,omitempty"`
	BusinessUnitName   *string       `json:"business_unit_name,omitempty"`
	BusinessUnitIDs    []string      `json:"business_unit_ids,omitempty"`
	BusinessUnitNames  []string      `json:"business_unit_names,omitempty"`
	ProjectID          *string       `json:"project_id,omitempty"`
	ProjectName        *string       `json:"project_name,omitempty"`
	StopReason         *string       `json:"stop_reason,omitempty"`
	ClientIP           *string       `json:"client_ip,omitempty"`
	UserEmail          *string       `json:"user_email,omitempty"`
	TokenUsage         *exportTokens `json:"token_usage,omitempty"`
	BatchDebug         *exportBatch  `json:"batch_debug,omitempty"`
}

type exportTokens struct {
	PromptTokens     int `json:"prompt_tokens,omitempty"`
	CompletionTokens int `json:"completion_tokens,omitempty"`
	TotalTokens      int `json:"total_tokens"`
}

type exportBatchModel struct {
	Usage exportTokens `json:"usage"`
}

type exportBatchAccounting struct {
	Cost            *float64                    `json:"cost,omitempty"`
	ModelBreakdowns map[string]exportBatchModel `json:"model_breakdowns,omitempty"`
}

type exportBatch struct {
	Accounting exportBatchAccounting `json:"accounting"`
}

func csvLogRow(row *Log) LogExportRow {
	out := LogExportRow{
		ID: row.ID, Timestamp: row.Timestamp, Status: row.Status, Object: row.Object,
		Provider: row.Provider, Model: row.Model, CanonicalModelName: row.CanonicalModelName,
		App: row.App, UserAgent: row.UserAgent, Latency: row.Latency, UpstreamLatency: row.UpstreamLatency, OverheadLatency: row.OverheadLatency,
		Cost: row.Cost, SessionID: row.SessionID, ServiceTier: row.ServiceTier,
		VirtualKeyID: row.VirtualKeyID, VirtualKeyName: row.VirtualKeyName,
		RoutingRuleID: row.RoutingRuleID, RoutingRuleName: row.RoutingRuleName,
		TeamID: row.TeamID, TeamName: row.TeamName, TeamIDs: row.TeamIDsParsed, TeamNames: row.TeamNamesParsed,
		CustomerID: row.CustomerID, CustomerName: row.CustomerName, CustomerIDs: row.CustomerIDsParsed, CustomerNames: row.CustomerNamesParsed,
		UserID: row.UserID, UserName: row.UserName, UserEmail: row.UserEmail,
		BusinessUnitID: row.BusinessUnitID, BusinessUnitName: row.BusinessUnitName,
		BusinessUnitIDs: row.BusinessUnitIDsParsed, BusinessUnitNames: row.BusinessUnitNamesParsed,
		ProjectID: row.ProjectID, ProjectName: row.ProjectName, StopReason: row.StopReason, ClientIP: row.ClientIP,
	}
	if usage := row.TokenUsageParsed; usage != nil {
		out.TokenUsage = &exportTokens{usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens}
	}
	if batch := row.BatchDebugParsed; batch != nil && batch.Accounting != nil {
		out.BatchDebug = &exportBatch{Accounting: exportBatchAccounting{Cost: batch.Accounting.Cost}}
		// The formatter needs the batch token fallback only when the row has no usage.
		if out.TokenUsage == nil && len(batch.Accounting.ModelBreakdowns) > 0 {
			models := make(map[string]exportBatchModel, len(batch.Accounting.ModelBreakdowns))
			for name, m := range batch.Accounting.ModelBreakdowns {
				models[name] = exportBatchModel{Usage: exportTokens{m.Usage.PromptTokens, m.Usage.CompletionTokens, m.Usage.TotalTokens}}
			}
			out.BatchDebug.Accounting.ModelBreakdowns = models
		}
	}
	return out
}

func logExportColumns(dialect string) string {
	columns := []string{"timestamp", "latency", "upstream_latency", "overhead_latency", "cost", "prompt_tokens", "completion_tokens", "total_tokens", "cached_read_tokens"}
	tooLarge := make([]string, 0, 40)
	// Cap the actual values admitted to the driver, including TEXT and SQLite VARCHAR.
	// An oversized row fails the export instead of truncating accounting or attribution.
	for _, part := range []struct {
		limit   int
		columns string
	}{
		{4096, "id status object_type provider model canonical_model_name app user_agent session_id service_tier virtual_key_id virtual_key_name routing_rule_id routing_rule_name team_id team_name customer_id customer_name user_id user_name user_email business_unit_id business_unit_name project_id project_name stop_reason client_ip"},
		{256 << 10, "token_usage batch_debug team_ids team_names customer_ids customer_names business_unit_ids business_unit_names"},
	} {
		for _, column := range strings.Fields(part.columns) {
			size := "length(" + column + ")" // ClickHouse length counts bytes.
			if dialect == "postgres" {
				size = "octet_length(" + column + ")"
			} else if dialect == "sqlite" {
				size = "length(CAST(" + column + " AS BLOB))"
			}
			check := fmt.Sprintf("%s > %d", size, part.limit)
			tooLarge = append(tooLarge, check)
			columns = append(columns, "CASE WHEN "+check+" THEN NULL ELSE "+column+" END AS "+column)
		}
	}
	return strings.Join(columns, ", ") + ", CASE WHEN " + strings.Join(tooLarge, " OR ") + " THEN 1 ELSE 0 END AS export_oversize"
}

// WalkLogExport reads one ordered, scoped snapshot without a COUNT, offsets, or
// retaining rows as it advances. A failed walk must not produce a download.
func (s *RDBLogStore) WalkLogExport(ctx context.Context, filters SearchFilters, pagination PaginationOptions, emit func(LogExportRow) error) error {
	if pagination.Limit < 1 || pagination.Limit > MaxLogExportRows || pagination.Offset != 0 ||
		pagination.AfterTimestamp != nil || pagination.AfterID != "" || filters.RootsOnly || filters.GroupSessions {
		return errors.New("invalid log export selection")
	}
	rows, err := s.logPageQuery(ctx, filters, pagination, logExportColumns(s.db.Dialector.Name())).Rows()
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var record struct {
			Log            `gorm:"embedded"`
			ExportOversize int `gorm:"column:export_oversize"`
		}
		if err := s.db.ScanRows(rows, &record); err != nil {
			return err
		}
		if record.ExportOversize != 0 {
			return ErrLogExportTooLarge
		}
		if err := record.DeserializeFields(); err != nil {
			return err
		}
		if err := emit(csvLogRow(&record.Log)); err != nil {
			return err
		}
	}
	return rows.Err()
}
