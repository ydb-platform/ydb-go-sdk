package config

import (
	"path"
	"slices"
)

type TopicReaderLabels struct {
	Endpoint, Database, Consumer, ReaderName string
}

type TopicCommitMetrics struct {
	Queued, Acknowledged func(count int64)
}

type TopicReaderMetrics struct {
	Received, Delivered           func(topic string, count int)
	ReceivedBytes                 func(count int)
	SessionError                  func(retry bool, err error)
	BindCommit                    func(topic string) TopicCommitMetrics
	BufferMessages, CreditBalance func(delta int64)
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

func chainValue[T any](a, b func(T)) func(T) {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(n T) {
			a(n)
			b(n)
		}
	}
}

func chainCommit(a, b func(string) TopicCommitMetrics) func(string) TopicCommitMetrics {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	default:
		return func(topic string) TopicCommitMetrics {
			first, next := a(topic), b(topic)

			return TopicCommitMetrics{
				Queued:       chainValue(first.Queued, next.Queued),
				Acknowledged: chainValue(first.Acknowledged, next.Acknowledged),
			}
		}
	}
}

type TopicReaderMetricsConfig struct {
	factories          []TopicReaderMetricsFactory
	endpoint, database string
}

func NewTopicReaderMetricsConfig(c *Common, endpoint, database string) TopicReaderMetricsConfig {
	if len(c.topicReaderMetrics) != 0 && database != "" {
		database = path.Clean("/" + database)
	}

	return TopicReaderMetricsConfig{factories: c.topicReaderMetrics, endpoint: endpoint, database: database}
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
		m.ReceivedBytes = chainValue(m.ReceivedBytes, next.ReceivedBytes)
		m.SessionError = chainMetric(m.SessionError, next.SessionError)
		m.BindCommit = chainCommit(m.BindCommit, next.BindCommit)
		m.BufferMessages = chainValue(m.BufferMessages, next.BufferMessages)
		m.CreditBalance = chainValue(m.CreditBalance, next.CreditBalance)
	}

	return m
}
