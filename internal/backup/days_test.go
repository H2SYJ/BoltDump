package backup

import (
	"testing"
	"time"

	"github.com/H2SYJ/BoltDump/internal/clickhouse"
)

func TestDayOfEpochTicks(t *testing.T) {
	for _, tc := range []struct {
		name, row, want string
		ticksPerSecond  int64
		zone            *time.Location
	}{
		{"before epoch", `{"d":-1}`, "1969-12-31", 1_000, time.UTC},
		{"at epoch", `{"d":0}`, "1970-01-01", 1_000, time.UTC},
		{"one tick before local midnight", `{"d":10799999999999}`, "1969-12-31", 1_000_000_000, time.FixedZone("UTC-3", -3*60*60)},
		{"at local midnight", `{"d":10800000000000}`, "1970-01-01", 1_000_000_000, time.FixedZone("UTC-3", -3*60*60)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := dayWriter{column: "d", dc: &clickhouse.DateColumn{Zone: tc.zone, EpochTicksPerSecond: tc.ticksPerSecond}}
			got, err := w.dayOf([]byte(tc.row))
			if err != nil || got != tc.want {
				t.Fatalf("dayOf(%s) = %q, %v; want %q", tc.row, got, err, tc.want)
			}
		})
	}
}
