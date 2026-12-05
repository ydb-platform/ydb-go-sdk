package balancer

import (
	"math"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
)

func TestEndpointElectorSelectsRandomEndpointFromBestPriority(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	connections := connectionMap(first, second)
	rand := &electorRand{intValue: 1}
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key()},
		{Key: second.Endpoint().Key()},
	}, connections, rand)

	selected := elector.Next()
	require.Same(t, second, selected)
}

func TestEndpointElectorUsesBestHealthyPriority(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	second.inFlight.Store(100)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key(), Priority: 2},
		{Key: second.Endpoint().Key(), Priority: 1},
	}, connectionMap(first, second), &electorRand{})

	selected := elector.Next()
	require.Same(t, second, selected)
}

func TestEndpointElectorPessimizationPromotesNextPriority(t *testing.T) {
	local := electorConnection(t, "local", 1, false)
	remote := electorConnection(t, "remote", 2, false)
	local.inFlight.Store(100)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: local.Endpoint().Key()},
		{Key: remote.Endpoint().Key(), Priority: 1},
	}, connectionMap(local, remote), &electorRand{})
	selected := elector.Next()
	require.Same(t, local, selected)

	local.banned.Store(true)
	elector.Refresh()
	selected = elector.Next()

	require.Same(t, remote, selected)
}

func TestEndpointElectorNeverSelectsExcludedEndpoint(t *testing.T) {
	preferred := electorConnection(t, "preferred", 1, true)
	excluded := electorConnection(t, "excluded", 2, false)
	preferred.inFlight.Store(100)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: preferred.Endpoint().Key()},
		{Key: excluded.Endpoint().Key(), Excluded: true},
	}, connectionMap(preferred, excluded), &electorRand{})

	selected := elector.Next()
	require.Same(t, preferred, selected)
}

func TestEndpointElectorReturnsEmptyWhenEveryEndpointIsExcluded(t *testing.T) {
	excluded := electorConnection(t, "excluded", 1, false)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: excluded.Endpoint().Key(), Excluded: true},
	}, connectionMap(excluded), &electorRand{})

	selected := elector.Next()
	require.Nil(t, selected)
}

func TestEndpointElectorPessimizeAndLastResort(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key()},
		{Key: second.Endpoint().Key()},
	}, connectionMap(first, second), &electorRand{})

	first.banned.Store(true)
	require.False(t, elector.Refresh(), "exactly 50% banned must not force discovery")
	selected := elector.Next()
	require.Same(t, second, selected)

	second.banned.Store(true)
	require.True(t, elector.Refresh())
	selected = elector.Next()
	require.Same(t, first, selected)
}

func TestEndpointElectorRefreshRestoresUnbannedConnection(t *testing.T) {
	preferred := electorConnection(t, "preferred", 1, true)
	fallback := electorConnection(t, "fallback", 2, false)
	elector := newEndpointElector(
		[]policy.EndpointPriority{
			{Key: preferred.Endpoint().Key()},
			{Key: fallback.Endpoint().Key(), Priority: 1},
		},
		connectionMap(preferred, fallback),
		&electorRand{},
	)

	selected := elector.Next()
	require.Same(t, fallback, selected)

	preferred.banned.Store(false)
	elector.Refresh()
	selected = elector.Next()
	require.Same(t, preferred, selected)
}

func TestEndpointElectorSkipsMissingConnections(t *testing.T) {
	preferred := electorConnection(t, "preferred", 1, false)
	fallback := electorConnection(t, "fallback", 2, false)
	banned := electorConnection(t, "banned", 4, true)
	missing := endpoint.New("missing", endpoint.WithID(7))
	connections := connectionMap(preferred, fallback, banned)
	priorities := []policy.EndpointPriority{
		{Key: preferred.Endpoint().Key(), Priority: 1},
		{Key: fallback.Endpoint().Key(), Priority: 2},
		{Key: banned.Endpoint().Key()},
		{Key: missing.Key()},
	}
	elector := newEndpointElector(priorities, connections, &electorRand{})
	elector.Refresh()

	selected := elector.Next()
	require.Same(t, preferred, selected)
}

func TestEndpointElectorEmpty(t *testing.T) {
	var zero endpointElector
	selected := zero.Next()
	require.Nil(t, selected)
	var nilElector *endpointElector
	require.False(t, nilElector.Refresh())

	empty := newEndpointElector([]policy.EndpointPriority{{}}, nil, nil)
	selected = empty.Next()
	require.Nil(t, selected)
	require.NotNil(t, empty.snapshot.Load())
}

func TestEndpointElectorBannedPriorityDoesNotCollideWithHealthyMaxPriority(t *testing.T) {
	healthy := electorConnection(t, "healthy", 1, false)
	banned := electorConnection(t, "banned", 2, true)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: healthy.Endpoint().Key(), Priority: math.MaxUint64},
		{Key: banned.Endpoint().Key()},
	}, connectionMap(healthy, banned), &electorRand{})

	selected := elector.Next()
	require.Same(t, healthy, selected)

	healthy.banned.Store(true)
	elector.Refresh()
	selected = elector.Next()
	require.True(t, selected == healthy || selected == banned)
}

func TestEndpointElectorForcesDiscoveryOnceAfterMostRecordsAreBanned(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	third := electorConnection(t, "third", 3, false)
	fallback := electorConnection(t, "fallback", 4, false)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key()},
		{Key: second.Endpoint().Key(), Priority: 1},
		{Key: third.Endpoint().Key(), Priority: 1},
		{Key: fallback.Endpoint().Key(), Priority: 1},
	}, connectionMap(first, second, third, fallback), &electorRand{})

	first.banned.Store(true)
	require.False(t, elector.Refresh(), "one unavailable best-bucket endpoint is only 25% of all records")
	second.banned.Store(true)
	require.False(t, elector.Refresh(), "exactly 50% banned must not force discovery")
	third.banned.Store(true)
	require.True(t, elector.Refresh(), "more than 50% banned must force discovery")
	require.False(t, elector.Refresh(), "remaining above the threshold must not force discovery repeatedly")

	first.banned.Store(false)
	second.banned.Store(false)
	elector.Refresh()
	first.banned.Store(true)
	require.False(t, elector.Refresh())
	second.banned.Store(true)
	require.True(t, elector.Refresh(), "crossing the threshold again must force a new discovery")
}

func TestEndpointElectorPessimizationThresholdIgnoresExcludedEndpoints(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	excluded := electorConnection(t, "excluded", 3, true)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key()},
		{Key: second.Endpoint().Key()},
		{Key: excluded.Endpoint().Key(), Excluded: true},
	}, connectionMap(first, second, excluded), &electorRand{})

	first.banned.Store(true)
	require.False(t, elector.Refresh(), "exactly half of eligible endpoints are banned")
	second.banned.Store(true)
	require.True(t, elector.Refresh(), "all eligible endpoints are banned")
}

func TestEndpointElectorChoosesLessBusyConnection(t *testing.T) {
	tests := []struct {
		name   string
		first  int
		second int
		loads  [3]int64
		want   int
	}{
		{"second wins", 0, 0, [3]int64{10, 2, 5}, 1},
		{"first wins", 1, 0, [3]int64{10, 2, 5}, 1},
		{"skip first index", 0, 1, [3]int64{10, 20, 1}, 2},
		{"last first index", 2, 1, [3]int64{10, 1, 5}, 1},
		{"tie keeps first zero", 0, 0, [3]int64{5, 5, 5}, 0},
		{"tie keeps first middle", 1, 0, [3]int64{5, 5, 5}, 1},
		{"tie keeps first last", 2, 0, [3]int64{5, 5, 5}, 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			connections := make([]*balancerConn, 3)
			priorities := make([]policy.EndpointPriority, 3)
			for i := range connections {
				c := electorConnection(t, "node", uint32(i+1), false)
				c.inFlight.Store(test.loads[i])
				connections[i] = c
				priorities[i] = policy.EndpointPriority{Key: c.Endpoint().Key()}
			}
			rand := &electorDrawsRand{t: t, draws: []int{test.first, test.second}, limits: []int{3, 2}}
			elector := newEndpointElector(priorities, connectionMap(connections...), rand)
			selected := elector.Next()
			require.Same(t, connections[test.want], selected)
			require.Equal(t, 2, rand.calls)
		})
	}
}

func TestEndpointElectorReadsCurrentLoadWithoutRefresh(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	first.inFlight.Store(10)
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: first.Endpoint().Key()}, {Key: second.Endpoint().Key()},
	}, connectionMap(first, second), &electorRand{})
	selected := elector.Next()
	require.Same(t, second, selected)
	first.inFlight.Store(0)
	second.inFlight.Store(10)
	selected = elector.Next()
	require.Same(t, first, selected)
}

func TestEndpointElectorConcurrentSelectionsAvoidBusyConnection(t *testing.T) {
	const workers = 16
	connections := []*balancerConn{
		electorConnection(t, "first", 1, false),
		electorConnection(t, "second", 2, false),
	}
	elector := newEndpointElector([]policy.EndpointPriority{
		{Key: connections[0].Endpoint().Key()}, {Key: connections[1].Endpoint().Key()},
	}, connectionMap(connections[0], connections[1]), nil)
	for busy := range connections {
		t.Run(strconv.Itoa(busy), func(t *testing.T) {
			idle := 1 - busy
			connections[busy].inFlight.Store(2 * workers)
			connections[idle].inFlight.Store(0)
			results := make(chan *balancerConn, workers)
			release := make(chan struct{})
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					connection := elector.Next()
					c := connection
					if c != nil {
						c.inFlight.Add(1)
					}
					results <- connection
					<-release
					if c != nil {
						c.inFlight.Add(-1)
					}
				}()
			}
			selected := make([]*balancerConn, workers)
			for i := range selected {
				selected[i] = <-results
			}
			heldBusy, heldIdle := connections[busy].inFlight.Load(), connections[idle].inFlight.Load()
			close(release)
			wg.Wait()

			for _, result := range selected {
				require.Same(t, connections[idle], result)
			}
			require.EqualValues(t, 2*workers, heldBusy)
			require.EqualValues(t, workers, heldIdle)
			require.EqualValues(t, 2*workers, connections[busy].inFlight.Load())
			require.Zero(t, connections[idle].inFlight.Load())
		})
	}
}

func TestEndpointElectorSingleCandidateNeedsNoRandomDraw(t *testing.T) {
	connection := electorConnection(t, "single", 1, false)
	rand := &electorDrawsRand{t: t}
	elector := newEndpointElector([]policy.EndpointPriority{{Key: connection.Endpoint().Key()}},
		connectionMap(connection), rand)
	selected := elector.Next()
	require.Same(t, connection, selected)
}

// cpu: Apple M3 Pro; go1.27.0 darwin/arm64; GOMAXPROCS=4.
// Measured with P2C on master 6b54e06b2, before rebase onto 800f7098.
// Median of five runs, one second per case.
//
//	GOTOOLCHAIN=go1.27.0 go test -run '^$' -bench '^BenchmarkEndpointElector$' \
//	  -benchmem -benchtime=1s -count=5 -cpu=4 ./internal/balancer
//
// BenchmarkEndpointElector/Equal/1/Serial-4              1.138 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1/Parallel-4            0.498 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1/Serial-4             1.142 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1/Parallel-4           0.506 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/2/Serial-4             19.150 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/2/Parallel-4          240.300 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/2/Serial-4            19.180 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/2/Parallel-4         245.100 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/9/Serial-4             20.650 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/9/Parallel-4          247.700 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/9/Serial-4            20.690 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/9/Parallel-4         242.900 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1000/Serial-4          22.120 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1000/Parallel-4       250.000 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1000/Serial-4         22.060 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1000/Parallel-4      250.900 ns/op     0 B/op   0 allocs/op
//
// Fixed loads measure selection cost, not RPC latency.
func BenchmarkEndpointElector(b *testing.B) {
	for _, size := range []int{1, 2, 9, 1000} {
		for _, skewed := range []bool{false, true} {
			name := "Equal"
			if skewed {
				name = "Skewed"
			}
			for _, parallel := range []bool{false, true} {
				mode := "Serial"
				if parallel {
					mode = "Parallel"
				}
				b.Run(name+"/"+strconv.Itoa(size)+"/"+mode, func(b *testing.B) {
					connections := make([]*balancerConn, size)
					priorities := make([]policy.EndpointPriority, size)
					for i := range connections {
						c := electorConnection(b, "node", uint32(i+1), false)
						if skewed {
							c.inFlight.Store(int64(i % 8))
						}
						connections[i] = c
						priorities[i] = policy.EndpointPriority{Key: c.Endpoint().Key()}
					}
					elector := newEndpointElector(priorities, connectionMap(connections...), xrand.New(xrand.WithLock()))
					b.ReportAllocs()
					b.ResetTimer()
					if parallel {
						b.RunParallel(func(pb *testing.PB) {
							for pb.Next() {
								if elector.Next() == nil {
									b.Error("no candidate")
								}
							}
						})
					} else {
						for range b.N {
							if elector.Next() == nil {
								b.Fatal("no candidate")
							}
						}
					}
				})
			}
		}
	}
}

type electorDrawsRand struct {
	electorRand

	t      *testing.T
	draws  []int
	limits []int
	calls  int
}

func (r *electorDrawsRand) Int(maximum int) int {
	require.Less(r.t, r.calls, len(r.draws), "unexpected random draw")
	require.Equal(r.t, r.limits[r.calls], maximum)
	result := r.draws[r.calls]
	r.calls++

	return result
}

func electorConnection(t testing.TB, address string, nodeID uint32, banned bool) *balancerConn {
	return testBalancerConn(t, endpoint.New(address, endpoint.WithID(nodeID)), banned)
}

func connectionMap(connections ...*balancerConn) map[endpoint.Key]*balancerConn {
	result := make(map[endpoint.Key]*balancerConn, len(connections))
	for _, connection := range connections {
		result[connection.Endpoint().Key()] = connection
	}

	return result
}

type electorRand struct {
	intValue int
}

func (*electorRand) Int64(int64) int64 { return 0 }

func (r *electorRand) Int(maximum int) int {
	return r.intValue % maximum
}

func (*electorRand) Shuffle(int, func(i, j int)) {}
