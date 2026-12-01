package config

import (
	"path"
	"slices"
)

type TopicReaderLabels struct {
	Endpoint, Database, Consumer, ReaderName string
}

type TopicReaderMetrics struct {
	Received, Delivered func(topic string, count int)
	ReceivedBytes       func(count int)
	SessionError        func(retry bool, err error)
}

type TopicReaderMetricsFactory func(labels TopicReaderLabels, listener bool) TopicReaderMetrics

func AddTopicReaderMetrics(c *Common, factory TopicReaderMetricsFactory) {
	if factory != nil {
		c.topicReaderMetrics = append(slices.Clip(c.topicReaderMetrics), factory)
	}
}

func chainMetric[A, B any](a, b func(A, B)) func(A, B) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(x A, y B) {
			a(x, y)
			b(x, y)
		}
	}
}

func chainBytes(a, b func(int)) func(int) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(n int) {
			a(n)
			b(n)
		}
	}
}

type TopicReaderMetricsConfig struct {
	factories          []TopicReaderMetricsFactory
	endpoint, database string
	onPanic            func(e any)
}

func NewTopicReaderMetricsConfig(c *Common, endpoint, database string) TopicReaderMetricsConfig {
	if len(c.topicReaderMetrics) != 0 && database != "" {
		database = path.Clean("/" + database)
	}

	return TopicReaderMetricsConfig{
		factories: c.topicReaderMetrics, endpoint: endpoint, database: database, onPanic: c.PanicCallback(),
	}
}

func (c TopicReaderMetricsConfig) Bind(consumer, readerName string, listener bool) TopicReaderMetrics {
	if len(c.factories) == 0 {
		return TopicReaderMetrics{}
	}
	if readerName == "" {
		readerName = "default"
	}

	labels := TopicReaderLabels{
		Endpoint: c.endpoint, Database: c.database, Consumer: consumer, ReaderName: readerName,
	}
	m := c.factories[0](labels, listener)
	for _, f := range c.factories[1:] {
		next := f(labels, listener)
		m.Received = chainMetric(m.Received, next.Received)
		m.Delivered = chainMetric(m.Delivered, next.Delivered)
		m.ReceivedBytes = chainBytes(m.ReceivedBytes, next.ReceivedBytes)
		m.SessionError = chainMetric(m.SessionError, next.SessionError)
	}
	if c.onPanic != nil {
		m.Received = guardMetric(m.Received, c.onPanic)
		m.Delivered = guardMetric(m.Delivered, c.onPanic)
		m.SessionError = guardMetric(m.SessionError, c.onPanic)
		if bytes := m.ReceivedBytes; bytes != nil {
			m.ReceivedBytes = func(n int) {
				defer recoverMetric(c.onPanic)
				bytes(n)
			}
		}
	}

	return m
}

// guardMetric routes a registry panic to the driver panic callback, as trace hooks do.
func guardMetric[A, B any](f func(A, B), onPanic func(e any)) func(A, B) {
	if f == nil {
		return nil
	}

	return func(a A, b B) {
		defer recoverMetric(onPanic)
		f(a, b)
	}
}

func recoverMetric(onPanic func(e any)) {
	if e := recover(); e != nil {
		onPanic(e)
	}
}
