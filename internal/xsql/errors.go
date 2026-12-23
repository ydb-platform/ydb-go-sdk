package xsql

import (
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsql/badconn"
)

var (
	ErrUnsupported         = driver.ErrSkip
	errDeprecated          = driver.ErrSkip
	errWrongQueryProcessor = errors.New("wrong query processor")
	errNotReadyConn        = badconn.New("conn not ready")

	// errBrokenConn is not retryable: joined with the error of the failed exec, it must not cause a repeat of the exec
	errBrokenConn = sql.ErrConnDone
)
