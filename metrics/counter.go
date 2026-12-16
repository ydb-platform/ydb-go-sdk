package metrics

// Counter counts values. Implementations may also expose Add(int64) or
// Add(float64) for batched increments.
type Counter interface {
	Inc()
}

// CounterVec returns Counter from CounterVec by labels
type CounterVec interface {
	With(labels map[string]string) Counter
}
