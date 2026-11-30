package telemetryotel

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMeterAggregatesAndUnregistersGauge(t *testing.T) {
	backend := &testMeter{callbacks: make(map[*metric.Callback]struct{})}
	meter := Meter(backend)
	desc := telemetry.Descriptor{Name: "sessions"}
	register := func(value int64, attrs ...telemetry.Attribute) func() error {
		t.Helper()
		remove, err := meter(desc, func(_ context.Context, observe func(int64, ...telemetry.Attribute)) error {
			observe(value, attrs...)

			return nil
		})
		if err != nil {
			t.Fatal(err)
		}

		return remove
	}
	check := func(want ...int64) {
		t.Helper()
		observer := &testObserver{}
		for callback := range backend.callbacks {
			if err := (*callback)(t.Context(), observer); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(observer.values, want) {
			t.Fatalf("observed values %v, want %v", observer.values, want)
		}
	}
	unregister := func(remove func() error) {
		t.Helper()
		if err := remove(); err != nil {
			t.Fatal(err)
		}
	}

	name := telemetry.Attribute{Key: "reader.name", Value: "default"}
	topic := telemetry.Attribute{Key: "topic", Value: "/local/topic"}
	active, idle := register(3, name, topic), register(0, topic, name)
	check(3)
	unregister(idle)
	unregister(idle)
	check(3)
	unregister(active)
	check()
	if len(backend.callbacks) != 0 {
		t.Fatal("last unregister left an OTel callback attached")
	}
	again := register(7, name, topic)
	check(7)
	unregister(again)
}

func TestMeterAggregatesAcrossProviderInstallation(t *testing.T) {
	const childEnv = "YDB_TEST_OTEL_PROVIDER_INSTALLATION_CHILD"
	if os.Getenv(childEnv) != "1" {
		// The global meter delegates only once per process.
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMeterAggregatesAcrossProviderInstallation$")
		child.Env = append(os.Environ(), childEnv+"=1")
		if output, err := child.CombinedOutput(); err != nil {
			t.Fatalf("provider installation subprocess: %v\n%s", err, output)
		}

		return
	}

	const name = "ydb.topic.reader.partition_session.count"
	adapter := Meter(otel.Meter("ydb"))
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() {
		if err := provider.Shutdown(t.Context()); err != nil {
			t.Error(err)
		}
	}()
	contribution := func(value int64) telemetry.Int64GaugeCallback {
		return func(_ context.Context, observe func(int64, ...telemetry.Attribute)) error {
			observe(value)

			return nil
		}
	}
	first := registerGauge(t, adapter, name, contribution(3))
	defer stopGauge(t, first)
	otel.SetMeterProvider(provider)
	second := registerGauge(t, adapter, name, contribution(7))
	defer stopGauge(t, second)

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &collected); err != nil {
		t.Fatal(err)
	}
	if len(collected.ScopeMetrics) != 1 || len(collected.ScopeMetrics[0].Metrics) != 1 {
		t.Fatalf("collected scopes and metrics %+v, want one scope with one metric", collected.ScopeMetrics)
	}
	got := collected.ScopeMetrics[0].Metrics[0]
	if got.Name != name {
		t.Fatalf("collected metric %q, want %q", got.Name, name)
	}
	gauge, ok := got.Data.(metricdata.Gauge[int64])
	if !ok {
		t.Fatalf("collected metric type %T, want int64 gauge", got.Data)
	}
	if len(gauge.DataPoints) != 1 || gauge.DataPoints[0].Value != 10 {
		t.Fatalf("collected data points %+v, want one point with value 10", gauge.DataPoints)
	}
}

func TestMeterKeepsSeparateAdaptersIndependent(t *testing.T) {
	backend := &testMeter{callbacks: make(map[*metric.Callback]struct{})}
	registerSessions(t, Meter(backend), 3)
	registerSessions(t, Meter(backend), 7)

	if got := collectValues(t, backend); !slices.Equal(got, []int64{3, 7}) {
		t.Fatalf("observed values %v, want separate observations [3 7]", got)
	}
}

func TestMeterStopsCollectionOnCancellation(t *testing.T) {
	for _, tt := range []struct {
		name      string
		callbacks int
	}{
		{"last callback cancels", 1},
		{"first of many callbacks cancels", 256},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			backend := &testMeter{callbacks: make(map[*metric.Callback]struct{})}
			adapter := Meter(backend)
			calls := 0
			for range tt.callbacks {
				stop := registerGauge(t, adapter, "sessions", func(
					ctx context.Context, observe func(int64, ...telemetry.Attribute),
				) error {
					calls++
					if calls == 1 {
						observe(3)
						cancel()
					}

					return ctx.Err()
				})
				t.Cleanup(func() { stopGauge(t, stop) })
			}
			if len(backend.callbacks) != 1 {
				t.Fatalf("registered %d OTel callbacks, want one", len(backend.callbacks))
			}

			observer := &testObserver{}
			for callback := range backend.callbacks {
				err := (*callback)(ctx, observer)
				if !errors.Is(err, context.Canceled) {
					t.Errorf("collection error = %v, want context.Canceled", err)
				} else if size := len(err.Error()); size > 64 {
					t.Errorf("collection error is %d bytes, want at most 64", size)
				}
			}
			if calls != 1 {
				t.Errorf("ran %d gauge callbacks, want one", calls)
			}
			if len(observer.values) != 0 {
				t.Errorf("observed %v after cancellation, want no observations", observer.values)
			}
		})
	}
}

func registerSessions(t *testing.T, adapter telemetry.Meter, value int64) {
	t.Helper()
	unregister, err := adapter(telemetry.Descriptor{Name: "sessions"}, func(
		_ context.Context, observe func(int64, ...telemetry.Attribute),
	) error {
		observe(value)

		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := unregister(); err != nil {
			t.Error(err)
		}
	})
}

func collectValues(t *testing.T, backend *testMeter) []int64 {
	t.Helper()
	observer := &testObserver{}
	for callback := range backend.callbacks {
		if err := (*callback)(t.Context(), observer); err != nil {
			t.Fatal(err)
		}
	}
	slices.Sort(observer.values)

	return observer.values
}

type testMeter struct {
	noop.Meter

	callbacks map[*metric.Callback]struct{}
}

func (m *testMeter) RegisterCallback(cb metric.Callback, _ ...metric.Observable) (metric.Registration, error) {
	m.callbacks[&cb] = struct{}{}

	return testRegistration{remove: func() { delete(m.callbacks, &cb) }}, nil
}

type testRegistration struct {
	noop.Registration

	remove func()
}

func (r testRegistration) Unregister() error {
	r.remove()

	return nil
}

type testObserver struct {
	noop.Observer

	values []int64
}

func (o *testObserver) ObserveInt64(_ metric.Int64Observable, value int64, _ ...metric.ObserveOption) {
	o.values = append(o.values, value)
}
