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
}

func NewTopicReaderMetricsConfig(c *Common, endpoint, database string) TopicReaderMetricsConfig {
	if c.topicReaderMetrics != nil && database != "" {
		database = path.Clean("/" + database)
	}

	return TopicReaderMetricsConfig{factory: c.topicReaderMetrics, endpoint: endpoint, database: database}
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

	return c.factory(labels, listener)
}
