package config

import "path"

type TopicReaderLabels struct {
	Endpoint, Database, Consumer, ReaderName string
}

type TopicReaderMetrics struct {
	Received, Delivered func(topic string, count int)
	ReceivedBytes       func(count int)
	SessionError        func(retry bool, err error)
}

type TopicReaderMetricsFactory func(labels TopicReaderLabels, listener bool) TopicReaderMetrics

// SetTopicReaderMetrics installs the topic reader metrics; the last metrics.WithTraces wins.
func SetTopicReaderMetrics(c *Common, factory TopicReaderMetricsFactory) {
	if factory != nil {
		c.topicReaderMetrics = factory
	}
}

type TopicReaderMetricsConfig struct {
	factory            TopicReaderMetricsFactory
	endpoint, database string
	onPanic            func(e any)
}

func NewTopicReaderMetricsConfig(c *Common, endpoint, database string) TopicReaderMetricsConfig {
	if c.topicReaderMetrics != nil && database != "" {
		database = path.Clean("/" + database)
	}

	return TopicReaderMetricsConfig{
		factory: c.topicReaderMetrics, endpoint: endpoint, database: database, onPanic: c.PanicCallback(),
	}
}

func (c TopicReaderMetricsConfig) Bind(consumer, readerName string, listener bool) TopicReaderMetrics {
	if c.factory == nil {
		return TopicReaderMetrics{}
	}
	if readerName == "" {
		readerName = "default"
	}

	labels := TopicReaderLabels{
		Endpoint: c.endpoint, Database: c.database, Consumer: consumer, ReaderName: readerName,
	}
	m := c.factory(labels, listener)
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
