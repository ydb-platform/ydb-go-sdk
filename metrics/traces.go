package metrics

import (
	"github.com/ydb-platform/ydb-go-sdk/v3"
	configPkg "github.com/ydb-platform/ydb-go-sdk/v3/config"
	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/observability"
)

func WithTraces(config Config) ydb.Option {
	if config == nil {
		return nil
	}
	config = config.WithSystem("ydb")
	topicMetrics := topicReaderMetrics(config)

	return ydb.MergeOptions(
		ydb.With(configPkg.WithBuildInfo(observability.MetricsChainName, observability.MetricsChainVersion)),
		ydb.With(func(c *configPkg.Config) { internalConfig.AddTopicReaderMetrics(&c.Common, topicMetrics) }),
		ydb.WithTraceDriver(driver(config)),
		ydb.WithTraceTable(table(config)),
		ydb.WithTraceQuery(query(config)),
		ydb.WithTraceScripting(scripting(config)),
		ydb.WithTraceScheme(scheme(config)),
		ydb.WithTraceCoordination(coordination(config)),
		ydb.WithTraceRatelimiter(ratelimiter(config)),
		ydb.WithTraceDiscovery(discovery(config)),
		ydb.WithTraceDatabaseSQL(DatabaseSQL(config)),
		ydb.WithTraceRetry(retry(config)),
	)
}
