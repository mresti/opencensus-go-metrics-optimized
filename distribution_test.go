package opencensus

import (
	"strconv"
	"testing"
	"time"

	"go.opencensus.io/stats"
	"go.opencensus.io/stats/view"
)

func TestDistributionAggregator_FlushRecordsEverySampleAcrossBatches(t *testing.T) {
	for _, n := range []int{0, 1, 127, 128, 129, 256, 257} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			p := uniqPrefix()
			m := stats.Float64(p+"/m", "v", stats.UnitDimensionless)
			schema, distView := registerHTTPView(t, p, m, view.Distribution(10, 50, 100))
			lastView := p + "/last_v"
			mustRegister(t, &view.View{
				Name:        lastView,
				Measure:     m,
				TagKeys:     tagKeys(schema),
				Aggregation: view.LastValue(),
			})

			agg := NewDistributionAggregator(DistributionConfig[HTTPLabels, float64]{
				Config:  Config[HTTPLabels]{Shards: 8, Interval: time.Hour, Schema: schema},
				Measure: m,
			})
			defer agg.Stop()

			k := HTTPLabels{User: "u1", Route: "/api", Status: "200"}
			for i := 1; i <= n; i++ {
				agg.Add(k, float64(i))
			}
			agg.flush()

			row := rowFor(t, distView, schema, k)
			if n == 0 {
				if row != nil {
					t.Fatalf("recorded %v for a key without samples", row.Data)
				}
				return
			}
			assertDistribution(t, row, n)
			assertLastValue(t, rowFor(t, lastView, schema, k), float64(n))
		})
	}
}

func assertDistribution(t *testing.T, row *view.Row, n int) {
	t.Helper()
	if row == nil {
		t.Fatal("combination not recorded")
	}
	d, ok := row.Data.(*view.DistributionData)
	if !ok {
		t.Fatalf("unexpected data type: %T", row.Data)
	}
	if d.Count != int64(n) {
		t.Errorf("count = %d; want %d", d.Count, n)
	}
	if want := float64(n * (n + 1) / 2); d.Sum() != want {
		t.Errorf("sum = %v; want %v", d.Sum(), want)
	}
	if d.Min != 1 || d.Max != float64(n) {
		t.Errorf("min/max = %v/%v; want 1/%d", d.Min, d.Max, n)
	}
}

func assertLastValue(t *testing.T, row *view.Row, want float64) {
	t.Helper()
	if row == nil {
		t.Fatal("combination not recorded in last-value view")
	}
	d, ok := row.Data.(*view.LastValueData)
	if !ok {
		t.Fatalf("unexpected data type: %T", row.Data)
	}
	if d.Value != want {
		t.Errorf("last value = %v; want %v (samples recorded out of order)", d.Value, want)
	}
}
