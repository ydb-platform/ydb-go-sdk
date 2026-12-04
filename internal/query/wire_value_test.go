package query

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/scanner"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/types"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/wirevalue"
)

func TestDecodeWireValuePartScansBenchmarkRows(t *testing.T) {
	columns := []*Ydb.Column{
		{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)},
		{Name: "score", Type: wireOptional(Ydb.Type_INT32)},
		{Name: "active", Type: wireOptional(Ydb.Type_BOOL)},
		{Name: "amount", Type: wireOptional(Ydb.Type_DOUBLE)},
		{Name: "name", Type: wireOptional(Ydb.Type_UTF8)},
		{Name: "payload", Type: wireOptional(Ydb.Type_STRING)},
	}
	original := &Ydb_Query.ExecuteQueryResponsePart{
		Status: Ydb.StatusIds_SUCCESS,
		ResultSet: &Ydb.ResultSet{Columns: columns, Rows: []*Ydb.Value{
			{Items: []*Ydb.Value{
				{Value: &Ydb.Value_Uint64Value{Uint64Value: 7}},
				{Value: &Ydb.Value_Int32Value{Int32Value: -12}},
				{Value: &Ydb.Value_BoolValue{BoolValue: true}},
				{Value: &Ydb.Value_DoubleValue{DoubleValue: 2.5}},
				{Value: &Ydb.Value_TextValue{TextValue: "alice"}},
				{Value: &Ydb.Value_BytesValue{BytesValue: []byte("binary")}},
			}},
			{Items: []*Ydb.Value{
				{Value: &Ydb.Value_Uint64Value{Uint64Value: 8}},
				{Value: &Ydb.Value_NullFlagValue{}},
				{Value: &Ydb.Value_NullFlagValue{}},
				{Value: &Ydb.Value_NullFlagValue{}},
				{Value: &Ydb.Value_NullFlagValue{}},
				{Value: &Ydb.Value_NullFlagValue{}},
			}},
		}},
	}
	frame, err := proto.Marshal(original)
	require.NoError(t, err)

	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	require.Equal(t, original.GetStatus(), part.Meta().GetStatus())
	for i, column := range columns {
		require.True(t, proto.Equal(column, part.Meta().GetResultSet().GetColumns()[i]))
	}
	require.Len(t, part.rows, 2)

	var id uint64
	var score *int32
	var active *bool
	var amount *float64
	var name *string
	var payload *[]byte
	dst := []any{&id, &score, &active, &amount, &name, &payload}
	require.NoError(t, part.row(0, columns).Scan(dst...))
	require.Equal(t, uint64(7), id)
	require.Equal(t, int32(-12), *score)
	require.True(t, *active)
	require.Equal(t, 2.5, *amount)
	require.Equal(t, "alice", *name)
	require.Equal(t, []byte("binary"), *payload)

	require.NoError(t, part.row(1, columns).Scan(dst...))
	require.Equal(t, uint64(8), id)
	require.Nil(t, score)
	require.Nil(t, active)
	require.Nil(t, amount)
	require.Nil(t, name)
	require.Nil(t, payload)
}

func TestDecodeWirePartAllocationsDoNotGrowWithRowCount(t *testing.T) {
	if runAllocationTestInSubprocess(t) {
		return
	}

	measure := func(count int) float64 {
		frame := benchmarkRowsFrame(t, count)
		var part *wirePart
		var err error
		allocs := testing.AllocsPerRun(20, func() {
			part, err = decodeWirePart(frame)
		})
		require.NoError(t, err)
		require.Equal(t, count, part.RowCount())
		require.Empty(t, part.Meta().GetResultSet().GetRows())

		var sum uint64
		for i := range count {
			var id uint64
			var value uint32
			require.NoError(t, part.row(i, part.Meta().GetResultSet().GetColumns()).Scan(&id, &value))
			require.Equal(t, uint64(i), id)
			require.Equal(t, uint32(i), value)
			sum += id
		}
		require.Equal(t, uint64(count*(count-1)/2), sum)

		return allocs
	}
	single := measure(1)
	large := measure(10000)
	require.LessOrEqual(t, large, single+1, "decoding more rows must not allocate intermediate row indexes")
}

func TestDecodePartPreservesMetadataAndUnknownFields(t *testing.T) {
	original := &Ydb_Query.ExecuteQueryResponsePart{
		Status:         Ydb.StatusIds_SUCCESS,
		ResultSetIndex: 2,
		ResultSet: &Ydb.ResultSet{
			Format:    Ydb.ResultSet_FORMAT_VALUE,
			Truncated: true,
			Columns:   []*Ydb.Column{{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)}},
			Rows:      []*Ydb.Value{{Items: []*Ydb.Value{{Value: &Ydb.Value_Uint64Value{Uint64Value: 13}}}}},
		},
	}
	frame, err := proto.Marshal(original)
	require.NoError(t, err)
	unknown := protowire.AppendTag(nil, 200, protowire.VarintType)
	unknown = protowire.AppendVarint(unknown, 9)
	frame = append(frame, unknown...)
	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	require.Equal(t, int64(2), part.Meta().GetResultSetIndex())
	require.True(t, part.Meta().GetResultSet().GetTruncated())
	require.Equal(t, unknown, []byte(part.Meta().ProtoReflect().GetUnknown()))
	require.Empty(t, part.Meta().GetResultSet().GetRows())
	require.Equal(t, 1, part.RowCount())

	for i := range frame {
		frame[i] = 0
	}
	var id uint64
	require.NoError(t, part.row(0, part.Meta().GetResultSet().GetColumns()).Scan(&id))
	require.Equal(t, uint64(13), id)
}

func TestDecodePartRejectsTruncatedResponse(t *testing.T) {
	frame := protowire.AppendTag(nil, 4, protowire.BytesType)
	frame = protowire.AppendVarint(frame, 10)
	frame = append(frame, 1)
	_, err := decodeWirePart(frame)
	require.Error(t, err)
}

func TestDecodeWirePartMergesRepeatedResultSets(t *testing.T) {
	var frame []byte
	for i, id := range []uint64{7, 8} {
		set := &Ydb.ResultSet{
			Rows:      []*Ydb.Value{{Items: []*Ydb.Value{{Value: &Ydb.Value_Uint64Value{Uint64Value: id}}}}},
			Truncated: i == 1,
		}
		if i == 0 {
			set.Columns = []*Ydb.Column{{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)}}
		}
		data, err := proto.Marshal(set)
		require.NoError(t, err)
		wrongWireType := protowire.AppendTag(nil, wirevalue.ResultSetRowsField, protowire.VarintType)
		data = append(protowire.AppendVarint(wrongWireType, 9), data...)
		data = protowire.AppendTag(data, 200, protowire.VarintType)
		data = protowire.AppendVarint(data, 10)
		frame = protowire.AppendTag(frame, wirevalue.PartResultSetField, wirevalue.PartResultSetWireType)
		frame = protowire.AppendBytes(frame, data)
	}
	frame = protowire.AppendTag(frame, wirevalue.PartResultSetField, protowire.VarintType)
	frame = protowire.AppendVarint(frame, 11)

	want := new(Ydb_Query.ExecuteQueryResponsePart)
	require.NoError(t, proto.Unmarshal(frame, want))
	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	wantRows := want.GetResultSet().GetRows()
	require.Equal(t, len(wantRows), part.RowCount())
	for i, row := range wantRows {
		var got uint64
		require.NoError(t, part.row(i, part.Meta().GetResultSet().GetColumns()).Scan(&got))
		require.Equal(t, row.GetItems()[0].GetUint64Value(), got)
	}
	want.ResultSet.Rows = nil
	require.True(t, proto.Equal(want, part.Meta()), "trailing metadata and unknown fields must match protobuf merging")
}

func TestDecodeWirePartPreservesEmptyRows(t *testing.T) {
	for _, tt := range []struct {
		name string
		rows []*Ydb.Value
	}{
		{name: "no rows"},
		{name: "one empty row", rows: []*Ydb.Value{{}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			frame, err := proto.Marshal(&Ydb_Query.ExecuteQueryResponsePart{ResultSet: &Ydb.ResultSet{Rows: tt.rows}})
			require.NoError(t, err)
			part, err := decodeWirePart(frame)
			require.NoError(t, err)
			require.Equal(t, len(tt.rows), part.RowCount())
			require.Empty(t, part.Meta().GetResultSet().GetRows())
			if len(tt.rows) != 0 {
				require.NoError(t, part.row(0, nil).Scan())
			}
		})
	}
}

func TestDecodeWirePartDefersOnlyRowContents(t *testing.T) {
	columns := []*Ydb.Column{{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)}}
	valid, err := proto.Marshal(&Ydb.ResultSet{
		Columns: columns,
		Rows:    []*Ydb.Value{{Items: []*Ydb.Value{{Value: &Ydb.Value_Uint64Value{Uint64Value: 42}}}}},
	})
	require.NoError(t, err)
	truncatedRow := protowire.AppendTag(bytes.Clone(valid), wirevalue.ResultSetRowsField, wirevalue.ResultSetRowsWireType)
	truncatedRow = append(protowire.AppendVarint(truncatedRow, 2), 0)
	malformedCell, err := proto.Marshal(&Ydb.ResultSet{Columns: columns})
	require.NoError(t, err)
	row := protowire.AppendTag(nil, wirevalue.ValueItemsField, wirevalue.ValueItemsWireType)
	row = protowire.AppendBytes(row, []byte{0xff})
	malformedCell = protowire.AppendTag(malformedCell, wirevalue.ResultSetRowsField, wirevalue.ResultSetRowsWireType)
	malformedCell = protowire.AppendBytes(malformedCell, row)

	for _, tt := range []struct {
		name      string
		data      []byte
		decodeErr bool
	}{
		{name: "invalid tag after row", data: append(bytes.Clone(valid), 0xff), decodeErr: true},
		{name: "truncated row after row", data: truncatedRow, decodeErr: true},
		{name: "malformed cell", data: malformedCell},
	} {
		t.Run(tt.name, func(t *testing.T) {
			frame := protowire.AppendTag(nil, wirevalue.PartResultSetField, wirevalue.PartResultSetWireType)
			frame = protowire.AppendBytes(frame, tt.data)
			part, err := decodeWirePart(frame)
			if tt.decodeErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err, "valid row framing must permit deferred cell decoding")
			require.Equal(t, 1, part.RowCount())
			var got uint64
			require.Error(t, part.row(0, columns).Scan(&got))
		})
	}
}

func TestWireRowHandlesUnknownAndMalformedFields(t *testing.T) {
	columns := []*Ydb.Column{{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)}}
	row, err := proto.Marshal(&Ydb.Value{Items: []*Ydb.Value{
		{Value: &Ydb.Value_Uint64Value{Uint64Value: 42}},
	}})
	require.NoError(t, err)
	row = protowire.AppendTag(row, 200, protowire.VarintType)
	row = protowire.AppendVarint(row, 9)

	t.Run("unknown field", func(t *testing.T) {
		part := &wirePart{frame: row, rows: []rowSpan{{end: uint32(len(row))}}}
		var got uint64
		require.NoError(t, part.row(0, columns).Scan(&got))
		require.Equal(t, uint64(42), got)
	})
	for name, frame := range map[string][]byte{
		"invalid tag":     {0xff},
		"truncated value": {0x62, 0x7f},
	} {
		t.Run(name, func(t *testing.T) {
			part := &wirePart{frame: frame, rows: []rowSpan{{end: uint32(len(frame))}}}
			var got uint64
			wireRow := part.row(0, columns)
			require.Error(t, wireRow.Scan(&got))
			require.Error(t, wireRow.ScanNamed(scanner.NamedRef("id", &got)))
		})
	}
}

func TestWireValueRowOtherScannersAndFallback(t *testing.T) {
	original := &Ydb_Query.ExecuteQueryResponsePart{ResultSet: &Ydb.ResultSet{
		Columns: []*Ydb.Column{
			{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)},
			{Name: "count", Type: wirePrimitive(Ydb.Type_UINT32)},
		},
		Rows: []*Ydb.Value{{Items: []*Ydb.Value{
			{Value: &Ydb.Value_Uint64Value{Uint64Value: 5}},
			{Value: &Ydb.Value_Uint32Value{Uint32Value: 9}},
		}}},
	}}
	frame, err := proto.Marshal(original)
	require.NoError(t, err)
	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	row := part.row(0, part.Meta().GetResultSet().GetColumns())

	var id uint64
	var count uint32
	require.NoError(t, row.ScanNamed(scanner.NamedRef("count", &count), scanner.NamedRef("id", &id)))
	require.Equal(t, uint64(5), id)
	require.Equal(t, uint32(9), count)

	var dst struct {
		ID    uint64 `sql:"id"`
		Count uint32 `sql:"count"`
	}
	require.NoError(t, row.ScanStruct(&dst))
	require.Equal(t, uint64(5), dst.ID)
	require.Equal(t, uint32(9), dst.Count)
	values := row.Values()
	require.Len(t, values, 2)
	var fromValues uint64
	require.NoError(t, value.CastTo(values[0], &fromValues))
	require.Equal(t, uint64(5), fromValues)
}

func TestWireRowRetainsScannerData(t *testing.T) {
	columns := []*Ydb.Column{{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)}}
	frame, err := proto.Marshal(&Ydb.Value{Items: []*Ydb.Value{
		{Value: &Ydb.Value_Uint64Value{Uint64Value: 42}},
	}})
	require.NoError(t, err)
	part := &wirePart{frame: frame, rows: []rowSpan{{end: uint32(len(frame))}}}
	row := part.row(0, columns)
	var got uint64
	require.NoError(t, row.Scan(&got))
	require.Equal(t, uint64(42), got)
	require.Nil(t, row.data.Load(), "positional scans must not create an index")
	require.NoError(t, row.ScanNamed(scanner.NamedRef("id", &got)))
	require.Equal(t, uint64(42), got)
	require.NotNil(t, row.data.Load(), "indexed scans must retain their state on the row")
	require.Same(t, row.data.Load(), row.scannerRow())
}

func TestWireRowsSelectFirstDuplicateColumn(t *testing.T) {
	columns := []*Ydb.Column{
		{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)},
		{Name: "other", Type: wirePrimitive(Ydb.Type_UINT64)},
		{Name: "id", Type: wirePrimitive(Ydb.Type_UINT64)},
	}
	frame, err := proto.Marshal(&Ydb_Query.ExecuteQueryResponsePart{ResultSet: &Ydb.ResultSet{
		Columns: columns,
		Rows: []*Ydb.Value{
			value.ToYDB(value.TupleValue(value.Uint64Value(1), value.Uint64Value(2), value.Uint64Value(3))).GetValue(),
			value.ToYDB(value.TupleValue(value.Uint64Value(4), value.Uint64Value(5), value.Uint64Value(6))).GetValue(),
		},
	}})
	require.NoError(t, err)
	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	for index := 0; index < part.RowCount(); index++ {
		row := part.row(index, columns)
		var id, other uint64
		require.NoError(t, row.ScanNamed(scanner.NamedRef("other", &other), scanner.NamedRef("id", &id)))
		require.Equal(t, uint64(index*3+1), id)
		require.Equal(t, uint64(index*3+2), other)
		var dst struct {
			ID    uint64 `sql:"id"`
			Other uint64 `sql:"other"`
		}
		require.NoError(t, row.ScanStruct(&dst))
		require.Equal(t, id, dst.ID)
		require.Equal(t, other, dst.Other)
		require.ErrorIs(t, row.ScanNamed(scanner.NamedRef("missing", &id)), scanner.ErrColumnsNotFoundInRow)
	}
}

func TestWireRowDefersUnknownTypeUntilAccess(t *testing.T) {
	frame, err := proto.Marshal(&Ydb.Value{Items: []*Ydb.Value{{}}})
	require.NoError(t, err)
	part := &wirePart{frame: frame, rows: []rowSpan{{end: uint32(len(frame))}}}
	var row *wireRow
	require.NotPanics(t, func() {
		row = part.row(0, []*Ydb.Column{{Name: "future", Type: wirePrimitive(1000000)}})
	})
	for range 2 {
		require.PanicsWithValue(t, "ydb: unexpected type 1000000", func() { row.Values() })
	}
}

func TestWireRowIndexesCellsAsTheyAreRequested(t *testing.T) {
	columns := make([]*Ydb.Column, 4)
	for i := range columns {
		columns[i] = &Ydb.Column{Name: fmt.Sprintf("column_%d", i), Type: wirePrimitive(Ydb.Type_UINT64)}
	}
	frame, err := proto.Marshal(&Ydb.Value{Items: []*Ydb.Value{
		{Value: &Ydb.Value_Uint64Value{Uint64Value: 1}},
		{Value: &Ydb.Value_Uint64Value{Uint64Value: 2}},
		{Value: &Ydb.Value_Uint64Value{Uint64Value: 3}},
	}})
	require.NoError(t, err)
	frame = append(frame, 0xff) // The fourth column has a malformed tag.
	part := &wirePart{frame: frame, rows: []rowSpan{{end: uint32(len(frame))}}}
	row := &indexedWireRow{wireRow: part.row(0, columns), cells: rowCells{data: frame}}
	var got uint64
	require.NoError(t, row.ScanColumn(1, &got))
	require.Equal(t, uint64(2), got)
	require.Len(t, row.spans, 2, "only the requested prefix should be indexed")
	remaining := row.cells.data

	require.NoError(t, row.ScanColumn(0, &got))
	require.Equal(t, uint64(1), got)
	require.Equal(t, remaining, row.cells.data, "cached columns must not advance the iterator")
	require.NoError(t, row.ScanColumn(2, &got))
	require.Equal(t, uint64(3), got)
	require.Len(t, row.spans, 3)

	require.Error(t, row.ScanColumn(3, &got))
	parseErr := row.cells.Err()
	require.Error(t, parseErr, "the iterator must retain the malformed suffix error")
	require.ErrorIs(t, row.ScanColumn(3, &got), parseErr)
	require.NoError(t, row.ScanColumn(0, &got))
	require.Equal(t, uint64(1), got, "a malformed suffix must not invalidate cached cells")
}

func TestWireRowIndexSkipsUnknownFieldsAndPreservesMissingCells(t *testing.T) {
	columns := []*Ydb.Column{
		{Name: "first", Type: wirePrimitive(Ydb.Type_UINT64)},
		{Name: "second", Type: wirePrimitive(Ydb.Type_UINT64)},
		{Name: "missing", Type: wirePrimitive(Ydb.Type_UINT64)},
	}
	frame := protowire.AppendTag(nil, 200, protowire.VarintType)
	frame = protowire.AppendVarint(frame, 9)
	for _, v := range []uint64{11, 22} {
		cell, err := proto.Marshal(&Ydb.Value{Value: &Ydb.Value_Uint64Value{Uint64Value: v}})
		require.NoError(t, err)
		frame = protowire.AppendTag(frame, wirevalue.ValueItemsField, wirevalue.ValueItemsWireType)
		frame = protowire.AppendBytes(frame, cell)
		frame = protowire.AppendTag(frame, 200, protowire.BytesType)
		frame = protowire.AppendBytes(frame, []byte("unknown"))
	}
	part := &wirePart{frame: frame, rows: []rowSpan{{end: uint32(len(frame))}}}
	row := part.row(0, columns)
	var got uint64
	require.NoError(t, row.ScanNamed(scanner.NamedRef("second", &got)))
	require.Equal(t, uint64(22), got)
	require.ErrorContains(t, row.ScanNamed(scanner.NamedRef("missing", &got)), "missing column 2")
	require.ErrorContains(t, row.ScanNamed(scanner.NamedRef("missing", &got)), "missing column 2")
	require.NoError(t, row.ScanNamed(scanner.NamedRef("first", &got)))
	require.Equal(t, uint64(11), got)
}

func TestWireValueRowScansComplexTypesWithoutProtobufValues(t *testing.T) {
	values := []value.Value{
		value.BoolValue(true),
		value.Uint32Value(12),
		value.DecimalValue(value.BigEndianUint128(1, 2), 22, 9),
		value.OptionalValue(value.NullValue(types.Int32)),
		value.ListValue(value.Int32Value(1), value.Int32Value(2)),
		value.DictValue(value.DictValueField{K: value.TextValue("key"), V: value.Int64Value(9)}),
		value.VariantValueTuple(value.TextValue("selected"), 1, types.NewTuple(types.Int32, types.Text)),
		value.PgValue(25, "text"),
	}
	columns := make([]*Ydb.Column, len(values))
	items := make([]*Ydb.Value, len(values))
	for i, v := range values {
		pb := value.ToYDB(v)
		columns[i] = &Ydb.Column{Name: fmt.Sprintf("column_%d", i), Type: pb.GetType()}
		items[i] = pb.GetValue()
	}
	original := &Ydb_Query.ExecuteQueryResponsePart{ResultSet: &Ydb.ResultSet{
		Columns: columns, Rows: []*Ydb.Value{{Items: items}},
	}}
	frame, err := proto.Marshal(original)
	require.NoError(t, err)
	part, err := decodeWirePart(frame)
	require.NoError(t, err)
	row := part.row(0, columns)
	require.Empty(t, part.Meta().GetResultSet().GetRows())

	scanned := make([]value.Value, len(values))
	dst := make([]any, len(values))
	for i := range scanned {
		dst[i] = &scanned[i]
	}
	require.NoError(t, row.Scan(dst...))
	returned := row.Values()
	for i, want := range values {
		require.Equal(t, want.Type().Yql(), scanned[i].Type().Yql(), "scan column %d", i)
		require.Equal(t, want.Yql(), scanned[i].Yql(), "scan column %d", i)
		require.Equal(t, want.Yql(), returned[i].Yql(), "values column %d", i)
	}
}

func TestOptionalScanDoesNotCopyPayloadForFallback(t *testing.T) {
	payload := strings.Repeat("x", 1024)
	for _, tt := range []struct {
		primitive Ydb.Type_PrimitiveTypeId
		source    value.Value
		dst       any
	}{
		{Ydb.Type_UTF8, value.TextValue(payload), new(string)},
		{Ydb.Type_STRING, value.BytesValue([]byte(payload)), new([]byte)},
	} {
		t.Run(tt.primitive.String(), func(t *testing.T) {
			if runAllocationTestInSubprocess(t) {
				return
			}

			data, err := proto.Marshal(value.ToYDB(tt.source).GetValue())
			require.NoError(t, err)
			cell, err := wirevalue.Parse(data)
			require.NoError(t, err)

			allocs := testing.AllocsPerRun(100, func() {
				if scanOptionalCell(tt.primitive, cell, tt.dst) {
					t.Fatal("expected fallback for single-pointer destination")
				}
			})
			require.Zero(t, allocs, "declining a destination should not copy the payload")
		})
	}
}

func TestScanWireOptionalDestinationPreservesValues(t *testing.T) {
	t.Run("Int32", func(t *testing.T) {
		testWireOptionalDestination[int32](t, value.Int32Value(1), value.Int32Value(2))
	})
	t.Run("Bool", func(t *testing.T) {
		testWireOptionalDestination[bool](t, value.BoolValue(true), value.BoolValue(false))
	})
	t.Run("Double", func(t *testing.T) {
		testWireOptionalDestination[float64](t, value.DoubleValue(1.5), value.DoubleValue(2.5))
	})
	t.Run("Utf8", func(t *testing.T) {
		testWireOptionalDestination[string](t, value.TextValue("first"), value.TextValue("second"))
	})
	t.Run("String", func(t *testing.T) {
		testWireOptionalDestination[[]byte](t, value.BytesValue([]byte("first")), value.BytesValue([]byte("second")))
	})
}

// AllocsPerRun counts allocations from every goroutine in the process.
func runAllocationTestInSubprocess(t *testing.T) bool {
	t.Helper()

	const env = "YDB_GO_SDK_ALLOCATION_TEST"
	if os.Getenv(env) == t.Name() {
		return false
	}

	pattern := "^" + strings.ReplaceAll(t.Name(), "/", "$/^") + "$"
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run="+pattern)
	cmd.Env = append(os.Environ(), env+"="+t.Name())
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)

	return true
}

func testWireOptionalDestination[T any](t *testing.T, first, second value.Value) {
	t.Helper()

	var got, want *T
	var savedGot, savedWant []*T
	for _, source := range []value.Value{
		value.OptionalValue(first),
		value.OptionalValue(second),
		value.NullValue(first.Type()),
		value.OptionalValue(first),
	} {
		typed := value.ToYDB(source)
		cell, err := proto.Marshal(typed.GetValue())
		require.NoError(t, err)
		require.NoError(t, value.CastTo(source, &want))
		require.NoError(t, scanWireValueDestination(typed.GetType(), source.Type(), cell, &got))
		clear(cell)
		savedGot = append(savedGot, got)
		savedWant = append(savedWant, want)
		require.Equal(t, savedWant, savedGot, "scanning %s must preserve previously scanned values", source.Yql())
	}
}

func wirePrimitive(id Ydb.Type_PrimitiveTypeId) *Ydb.Type {
	return &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: id}}
}

func decodeWirePart(data []byte) (*wirePart, error) {
	return decodeOwnedPart(bytes.Clone(data), new(Ydb_Query.ExecuteQueryResponsePart))
}

func wireOptional(id Ydb.Type_PrimitiveTypeId) *Ydb.Type {
	return &Ydb.Type{Type: &Ydb.Type_OptionalType{OptionalType: &Ydb.OptionalType{Item: wirePrimitive(id)}}}
}
