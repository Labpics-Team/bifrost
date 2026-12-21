package logstore

import (
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func TestTimestampBoundClickHouseRoundsTowardTheRange(t *testing.T) {
	base := time.Date(2026, 10, 9, 12, 0, 0, 0, time.UTC)
	inside := base.Add(500 * time.Microsecond)

	cases := []struct {
		name   string
		t      time.Time
		side   timeBoundSide
		wantMs int64
	}{
		{"aligned lower stays", base, lowerTimeBound, base.UnixMilli()},
		{"aligned upper stays", base, upperTimeBound, base.UnixMilli()},
		{"lower inside a millisecond rounds up", inside, lowerTimeBound, base.UnixMilli() + 1},
		{"upper inside a millisecond rounds down", inside, upperTimeBound, base.UnixMilli()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			placeholder, arg := timestampBound("clickhouse", tc.t, tc.side)
			if placeholder != "fromUnixTimestamp64Milli(?)" {
				t.Fatalf("placeholder = %q", placeholder)
			}
			if arg != tc.wantMs {
				t.Fatalf("arg = %v, want %d", arg, tc.wantMs)
			}
		})
	}
}

func TestTimestampBoundOtherDialectsBindTheTimeAsIs(t *testing.T) {
	inside := time.Date(2026, 10, 9, 12, 0, 0, 500_000, time.UTC)
	for _, side := range []timeBoundSide{lowerTimeBound, upperTimeBound} {
		placeholder, arg := timestampBound("postgres", inside, side)
		if placeholder != "?" || arg != inside {
			t.Fatalf("side %d: got (%q, %v), want (\"?\", %v)", side, placeholder, arg, inside)
		}
	}
}

func TestSQLiteHistogramBucketPreservesTimestampSemantics(t *testing.T) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	timestamps := []any{nil, "malformed", 2451545.0, "0000-01-01", "9999-12-31 23:59:59.9999"}
	zones := []*time.Location{time.UTC, time.FixedZone("east", 5*3600+45*60), time.FixedZone("west", -3*3600-30*60)}
	for _, boundary := range []time.Time{time.Unix(-86400, 0), time.Unix(0, 0), time.Unix(1767225600, 0), time.Unix(2147483647, 0)} {
		for _, offset := range []time.Duration{-time.Millisecond, -500 * time.Microsecond, -time.Nanosecond, 0, time.Nanosecond, time.Millisecond} {
			for _, zone := range zones {
				timestamps = append(timestamps, boundary.Add(offset).In(zone).Format(time.RFC3339Nano))
			}
		}
	}

	// Keep integer-epoch extraction equivalent to text conversion across old offsets
	// and bucket-edge fractions, with floor semantics on both sides of 1970.
	for _, bucketSize := range []int64{1, 17, 60, 900, 3600, 86400} {
		t.Run(fmt.Sprint(bucketSize), func(t *testing.T) {
			stmt, err := db.Prepare(fmt.Sprintf(
				"SELECT %s, epoch - ((epoch %% ?) + ?) %% ? FROM (SELECT CAST(strftime('%%s', ?) AS INTEGER) AS epoch, ? AS timestamp)",
				sqliteFloorBucket("timestamp", bucketSize),
			))
			if err != nil {
				t.Fatal(err)
			}
			defer stmt.Close()
			for _, timestamp := range timestamps {
				var actual, previous sql.NullInt64
				if err := stmt.QueryRow(bucketSize, bucketSize, bucketSize, timestamp, timestamp).Scan(&actual, &previous); err != nil {
					t.Fatalf("bucket for %v: %v", timestamp, err)
				}
				if actual != previous {
					t.Fatalf("bucket for %v: got %v, previously %v", timestamp, actual, previous)
				}
			}
		})
	}
}
