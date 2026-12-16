package kv_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"testing/synctest"
	"time"

	"slo/internal/framework"
	"slo/internal/generator"
	"slo/internal/kv"
)

func TestWorkloadDefaultsAndOverrides(t *testing.T) {
	fw := &framework.Framework{Config: &framework.Config{}}

	for _, test := range []struct {
		name       string
		args       []string
		read       time.Duration
		write      time.Duration
		partitions uint
	}{
		{
			name:       "defaults",
			read:       100 * time.Millisecond,
			write:      100 * time.Millisecond,
			partitions: 30,
		},
		{
			name:       "explicit flags",
			args:       []string{"-read-timeout=200", "-write-timeout=300", "-min-partition-count=12"},
			read:       200 * time.Millisecond,
			write:      300 * time.Millisecond,
			partitions: 12,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			setArgs(t, test.args...)

			params := kv.ParseParams(fw, "test", nil)
			t.Cleanup(params.RetryBudget.Stop)

			if got := params.ReadTimeout; got != test.read {
				t.Errorf("read timeout = %v, want %v", got, test.read)
			}
			if got := params.WriteTimeout; got != test.write {
				t.Errorf("write timeout = %v, want %v", got, test.write)
			}
			if got := params.MinPartitionCount; got != test.partitions {
				t.Errorf("initial partition count = %d, want %d", got, test.partitions)
			}
		})
	}
}

func TestSlowWriteSucceedsDuringPrefillAndTimesOutDuringRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		cfg := &framework.Config{}
		metrics, err := framework.NewMetrics(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		fw := &framework.Framework{Config: cfg, Metrics: metrics, Logger: framework.NewLogger()}
		db := &delayedDatabase{}
		workload := kv.New(fw, kv.Params{
			WriteTimeout: 100 * time.Millisecond,
			WriteRPS:     1,
			PrefillCount: 1,
		}, db)

		if err := workload.Setup(ctx); err != nil {
			t.Fatalf("setup failed for a 150 ms write: %v", err)
		}

		db.afterWrite = cancel
		if err := workload.Run(ctx); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(db.lastWriteErr, context.DeadlineExceeded) {
			t.Errorf("run write error = %v, want %v", db.lastWriteErr, context.DeadlineExceeded)
		}
		if db.completedWrites != 1 {
			t.Errorf("completed writes = %d, want 1 prefill write", db.completedWrites)
		}
	})
}

func setArgs(t *testing.T, args ...string) {
	t.Helper()

	original := os.Args
	t.Cleanup(func() { os.Args = original })
	os.Args = append([]string{"workload"}, args...)
}

type delayedDatabase struct {
	afterWrite      func()
	lastWriteErr    error
	completedWrites int
}

func (d *delayedDatabase) CreateTable(context.Context) error { return nil }

func (d *delayedDatabase) DropTable(context.Context) error { return nil }

func (d *delayedDatabase) Close(context.Context) error { return nil }

func (d *delayedDatabase) Read(context.Context, generator.RowID) (generator.Row, int, error) {
	return generator.Row{}, 0, nil
}

func (d *delayedDatabase) Write(ctx context.Context, _ generator.Row) (int, error) {
	if d.afterWrite != nil {
		defer d.afterWrite()
	}

	timer := time.NewTimer(150 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		d.lastWriteErr = ctx.Err()

		return 1, d.lastWriteErr
	case <-timer.C:
		d.completedWrites++

		return 1, nil
	}
}
