//go:build integration
// +build integration

package integration

import (
	"bytes"
	"context"
	"testing"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/sugar"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/types"
)

func BenchmarkEmbeddingTransfer(b *testing.B) {
	const dimensions = 768
	embedding := make([]float32, dimensions)
	for i := range embedding {
		embedding[i] = float32(i) / dimensions
	}

	ctx := context.Background()
	db, err := ydb.Open(ctx, "grpc://localhost:2136/local", ydb.WithAnonymousCredentials())
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close(ctx)

	client := db.Query()
	benchmarks := []struct {
		name      string
		statement string
		value     func() types.Value
	}{
		{
			name: "ListFloat_Knn",
			statement: `DECLARE $embedding AS List<Float>;
				SELECT Untag(Knn::ToBinaryStringFloat($embedding), "FloatVector");`,
			value: func() types.Value {
				items := make([]types.Value, len(embedding))
				for i, v := range embedding {
					items[i] = types.FloatValue(v)
				}
				return types.ListValue(items...)
			},
		},
		{
			name:      "Bytes_Embedding",
			statement: `DECLARE $embedding AS String; SELECT $embedding;`,
			value:     func() types.Value { return sugar.Embedding(embedding...) },
		},
	}

	var expected []byte
	for _, benchmark := range benchmarks {
		row, err := client.QueryRow(ctx, benchmark.statement, query.WithParameters(
			table.NewQueryParameters(table.ValueParam("$embedding", benchmark.value())),
		))
		if err != nil {
			b.Fatal(err)
		}
		var got []byte
		if err := row.Scan(&got); err != nil {
			b.Fatal(err)
		}
		if expected == nil {
			expected = got
		} else if !bytes.Equal(expected, got) {
			b.Fatal("client and server serialized embeddings differ")
		}
	}

	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				row, err := client.QueryRow(ctx, benchmark.statement, query.WithParameters(
					table.NewQueryParameters(table.ValueParam("$embedding", benchmark.value())),
				))
				if err != nil {
					b.Fatal(err)
				}
				var got []byte
				if err := row.Scan(&got); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
