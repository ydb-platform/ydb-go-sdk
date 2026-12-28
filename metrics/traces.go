package metrics

import (
	"github.com/ydb-platform/ydb-go-sdk/v3"
	configPkg "github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/observability"
)

func WithTraces(config Config) ydb.Option {
	if config == nil {
		return nil
	}
	rootDescriptors, _ := config.(RegistryWithDescriptors)
	rootGaugeDescriptors, _ := config.(RegistryWithGaugeDescriptors)
	config = config.WithSystem("ydb")

	return ydb.MergeOptions(
		ydb.With(configPkg.WithBuildInfo(observability.MetricsChainName, observability.MetricsChainVersion)),
		ydb.WithTraceDriver(driver(config)),
		withTopicMetrics(config, rootDescriptors, rootGaugeDescriptors),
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
