package bind

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/params"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/types"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xstring"
)

var (
	errUnsupportedType         = errors.New("unsupported type")
	errNilValuerInCollection   = fmt.Errorf("nil driver.Valuer in collection: %w", errUnsupportedType)
	errUnnamedParam            = errors.New("unnamed param")
	errMultipleQueryParameters = errors.New("only one query arg *table.QueryParameters allowed")
)

const sqlPackagePath = "database/sql"

var (
	uuidType    = reflect.TypeFor[uuid.UUID]()
	uuidPtrType = reflect.TypeFor[*uuid.UUID]()
	valuerType  = reflect.TypeFor[driver.Valuer]()
)

func asUUID(v any) (value.Value, bool) {
	switch reflect.TypeOf(v) {
	case uuidType:
		return value.Uuid(v.(uuid.UUID)), true //nolint:forcetypeassert
	case uuidPtrType:
		vv := v.(*uuid.UUID) //nolint:forcetypeassert
		if vv == nil {
			return value.NullValue(types.UUID), true
		}

		return value.OptionalValue(value.Uuid(*v.(*uuid.UUID))), true //nolint:forcetypeassert
	}

	return nil, false
}

func asSQLNull(v any) (value.Value, bool) {
	switch x := v.(type) {
	case sql.NullBool:
		return wrapWithNulls(x.Valid, value.BoolValue(x.Bool), types.Bool), true
	case sql.NullFloat64:
		return wrapWithNulls(x.Valid, value.DoubleValue(x.Float64), types.Double), true
	case sql.NullInt16:
		return wrapWithNulls(x.Valid, value.Int16Value(x.Int16), types.Int16), true
	case sql.NullInt32:
		return wrapWithNulls(x.Valid, value.Int32Value(x.Int32), types.Int32), true
	case sql.NullInt64:
		return wrapWithNulls(x.Valid, value.Int64Value(x.Int64), types.Int64), true
	case sql.NullString:
		return wrapWithNulls(x.Valid, value.TextValue(x.String), types.Text), true
	case sql.NullTime:
		return wrapWithNulls(x.Valid, value.TimestampValueFromTime(x.Time), types.Timestamp), true
	}

	return nil, false
}

func wrapWithNulls(valid bool, val value.Value, t types.Type) value.Value {
	if valid {
		return value.OptionalValue(val)
	}

	return value.NullValue(t)
}

func isSQLNullGeneric(rv reflect.Value) bool {
	return rv.Kind() == reflect.Struct && strings.HasPrefix(rv.Type().String(), "sql.Null[") &&
		rv.FieldByName("V").IsValid() && rv.FieldByName("Valid").Kind() == reflect.Bool
}

func asSQLNullGeneric(rv reflect.Value, inCollection bool) (value.Value, error) {
	inner := rv.FieldByName("V").Interface()
	if rv.FieldByName("Valid").Bool() {
		val, err := convertValue(inner, inCollection)
		if err != nil {
			return nil, err
		}

		return value.OptionalValue(val), nil
	}

	if inner == nil {
		if inCollection {
			return nil, xerrors.WithStackTrace(errNilValuerInCollection)
		}

		return value.LiteralNullValue(), nil
	}

	typ, err := toType(inner)
	if err != nil {
		typ = types.Text
	}

	return value.NullValue(typ), nil
}

func sqlNullPointerValue(p reflect.Value) value.Value {
	t := p.Type().Elem()
	if t.PkgPath() != sqlPackagePath {
		return value.LiteralNullValue()
	}

	rv := p.Elem()
	if !rv.IsValid() {
		rv = reflect.Zero(t)
	}
	if b, ok := rv.Interface().(sql.NullByte); ok {
		return wrapWithNulls(b.Valid, value.Uint8Value(b.Byte), types.Uint8)
	}
	if v, ok := asSQLNull(rv.Interface()); ok {
		return v
	}
	if isSQLNullGeneric(rv) {
		inner := rv.FieldByName("V")
		switch inner.Interface().(type) {
		case time.Time, uuid.UUID, []byte:
		case driver.Valuer, json.Marshaler:
			return value.LiteralNullValue()
		default:
			if reflectBaseTypes[inner.Kind()] == nil {
				return value.LiteralNullValue()
			}
		}
		if v, err := asSQLNullGeneric(rv, false); err == nil {
			return v
		}
	}

	return value.LiteralNullValue()
}

var reflectBaseTypes = map[reflect.Kind]reflect.Type{
	reflect.String:  reflect.TypeFor[string](),
	reflect.Int:     reflect.TypeFor[int](),
	reflect.Int8:    reflect.TypeFor[int8](),
	reflect.Int16:   reflect.TypeFor[int16](),
	reflect.Int32:   reflect.TypeFor[int32](),
	reflect.Int64:   reflect.TypeFor[int64](),
	reflect.Uint:    reflect.TypeFor[uint](),
	reflect.Uint8:   reflect.TypeFor[uint8](),
	reflect.Uint16:  reflect.TypeFor[uint16](),
	reflect.Uint32:  reflect.TypeFor[uint32](),
	reflect.Uint64:  reflect.TypeFor[uint64](),
	reflect.Float32: reflect.TypeFor[float32](),
	reflect.Float64: reflect.TypeFor[float64](),
	reflect.Bool:    reflect.TypeFor[bool](),
}

// tryConvertToBaseType attempts to convert a value to a base type and returns the converted value if successful.
// Returns nil if conversion is not possible or not needed.
func tryConvertToBaseType(rv reflect.Value) any {
	rt := rv.Type()
	kind := rt.Kind()

	baseType, ok := reflectBaseTypes[kind]
	if !ok {
		return nil
	}

	if !rv.CanConvert(baseType) {
		return nil
	}

	return rv.Convert(baseType).Interface()
}

func toType(v any) (_ types.Type, err error) { //nolint:funlen,gocyclo
	switch x := v.(type) {
	case reflect.Value:
		return toType(x.Interface())
	case bool:
		return types.Bool, nil
	case int:
		return types.Int32, nil
	case uint:
		return types.Uint32, nil
	case int8:
		return types.Int8, nil
	case uint8:
		return types.Uint8, nil
	case int16:
		return types.Int16, nil
	case uint16:
		return types.Uint16, nil
	case int32:
		return types.Int32, nil
	case uint32:
		return types.Uint32, nil
	case int64:
		return types.Int64, nil
	case uint64:
		return types.Uint64, nil
	case float32:
		return types.Float, nil
	case float64:
		return types.Double, nil
	case []byte:
		return types.Bytes, nil
	case string:
		return types.Text, nil
	case uuid.UUID:
		return types.UUID, nil
	case [16]byte:
		return nil, xerrors.Wrap(value.ErrIssue1501BadUUID)
	case time.Time:
		return types.Timestamp, nil
	case time.Duration:
		return types.Interval, nil
	case json.Marshaler:
		return types.JSON, nil
	default:
		rv := reflect.ValueOf(x)
		if converted := tryConvertToBaseType(rv); converted != nil {
			return toType(converted)
		}

		kind := reflect.TypeOf(x).Kind()
		switch kind {
		case reflect.Slice, reflect.Array:
			v := reflect.ValueOf(x)
			// Special handling for byte slices ([]byte and type aliases)
			if v.Type().Elem().Kind() == reflect.Uint8 {
				return types.Bytes, nil
			}
			t, err := toType(reflect.New(v.Type().Elem()).Elem().Interface())
			if err != nil {
				return nil, xerrors.WithStackTrace(
					fmt.Errorf("cannot parse slice item type %T: %w",
						x, errUnsupportedType,
					),
				)
			}

			return types.NewList(t), nil
		case reflect.Map:
			v := reflect.ValueOf(x)

			keyType, err := toType(reflect.New(v.Type().Key()).Interface())
			if err != nil {
				return nil, fmt.Errorf("cannot parse %T map key: %w",
					reflect.New(v.Type().Key()).Interface(), err,
				)
			}
			valueType, err := toType(reflect.New(v.Type().Elem()).Interface())
			if err != nil {
				return nil, fmt.Errorf("cannot parse %T map value: %w",
					v.MapKeys()[0].Interface(), err,
				)
			}

			return types.NewDict(keyType, valueType), nil
		case reflect.Struct:
			v := reflect.ValueOf(x)

			fields := make([]types.StructField, v.NumField())

			for i := range fields {
				kk, has := v.Type().Field(i).Tag.Lookup("sql")
				if !has {
					return nil, xerrors.WithStackTrace(
						fmt.Errorf("cannot parse %v as key field of struct: %w",
							v.Field(i).Interface(), errUnsupportedType,
						),
					)
				}
				tt, err := toType(v.Field(i).Interface())
				if err != nil {
					return nil, xerrors.WithStackTrace(
						fmt.Errorf("cannot parse %v as values of dict: %w",
							v.Field(i).Interface(), errUnsupportedType,
						),
					)
				}

				fields[i] = types.StructField{
					Name: kk,
					T:    tt,
				}
			}

			return types.NewStruct(fields...), nil
		default:
			return nil, xerrors.WithStackTrace(
				fmt.Errorf("%T: %w. Create issue for support new type %s",
					x, errUnsupportedType, supportNewTypeLink(x),
				),
			)
		}
	}
}

func toValue(v any) (value.Value, error) {
	return convertValue(v, false)
}

//nolint:gocyclo,funlen
func convertValue(v any, inCollection bool) (_ value.Value, err error) {
	if x, ok := asUUID(v); ok {
		return x, nil
	}

	if nullValue, ok := asSQLNull(v); ok {
		return nullValue, nil
	}

	if rv := reflect.ValueOf(v); isSQLNullGeneric(rv) {
		if val, err := asSQLNullGeneric(rv, inCollection); err == nil || errors.Is(err, errNilValuerInCollection) {
			return val, err
		}
	}

	if valuer, ok := v.(driver.Valuer); ok {
		rv := reflect.ValueOf(valuer)
		if rv.Kind() == reflect.Pointer && rv.IsNil() && rv.Type().Elem().Implements(valuerType) {
			if inCollection {
				return nil, xerrors.WithStackTrace(errNilValuerInCollection)
			}

			return sqlNullPointerValue(rv), nil
		}

		v, err = valuer.Value()
		if err != nil {
			return nil, xerrors.WithStackTrace(fmt.Errorf("driver.Valuer error: %w", err))
		}
	}

	if x, ok := asUUID(v); ok {
		return x, nil
	}

	switch x := v.(type) {
	case nil:
		return value.VoidValue(), nil
	case reflect.Value:
		return convertValue(x.Interface(), inCollection)
	case value.Value:
		return x, nil
	}

	if vv := reflect.ValueOf(v); vv.Kind() == reflect.Pointer {
		if vv.IsNil() {
			tt, err := toType(reflect.New(vv.Type().Elem()).Elem().Interface())
			if err != nil {
				return nil, xerrors.WithStackTrace(
					fmt.Errorf("cannot parse type of %T: %w",
						v, err,
					),
				)
			}

			return value.NullValue(tt), nil
		}

		vv, err := convertValue(vv.Elem().Interface(), inCollection)
		if err != nil {
			return nil, xerrors.WithStackTrace(
				fmt.Errorf("cannot parse value of %T: %w",
					v, err,
				),
			)
		}

		return value.OptionalValue(vv), nil
	}

	switch x := v.(type) {
	case reflect.Value:
		return convertValue(x.Interface(), inCollection)
	case value.Value:
		return x, nil
	case bool:
		return value.BoolValue(x), nil
	case int:
		return value.Int32Value(int32(x)), nil
	case uint:
		return value.Uint32Value(uint32(x)), nil
	case int8:
		return value.Int8Value(x), nil
	case uint8:
		return value.Uint8Value(x), nil
	case int16:
		return value.Int16Value(x), nil
	case uint16:
		return value.Uint16Value(x), nil
	case int32:
		return value.Int32Value(x), nil
	case uint32:
		return value.Uint32Value(x), nil
	case int64:
		return value.Int64Value(x), nil
	case uint64:
		return value.Uint64Value(x), nil
	case float32:
		return value.FloatValue(x), nil
	case float64:
		return value.DoubleValue(x), nil
	case []byte:
		return value.BytesValue(x), nil
	case string:
		return value.TextValue(x), nil
	case []string:
		items := make([]value.Value, len(x))
		for i := range x {
			items[i] = value.TextValue(x[i])
		}

		return value.ListValue(items...), nil
	case value.UUIDIssue1501FixedBytesWrapper:
		return value.UUIDWithIssue1501Value(x.AsBytesArray()), nil
	case [16]byte:
		return nil, xerrors.Wrap(value.ErrIssue1501BadUUID)
	case time.Time:
		return value.TimestampValueFromTime(x), nil
	case time.Duration:
		return value.IntervalValueFromDuration(x), nil
	case json.Marshaler:
		bytes, err := x.MarshalJSON()
		if err != nil {
			return nil, xerrors.WithStackTrace(err)
		}

		return value.JSONValue(xstring.FromBytes(bytes)), nil
	default:
		rv := reflect.ValueOf(x)
		if converted := tryConvertToBaseType(rv); converted != nil {
			return toValue(converted)
		}

		kind := reflect.TypeOf(x).Kind()
		switch kind {
		case reflect.Slice, reflect.Array:
			v := reflect.ValueOf(x)
			// Special handling for byte slices ([]byte and type aliases)
			if v.Type().Elem().Kind() == reflect.Uint8 {
				if kind == reflect.Array {
					// reflect.Value.Bytes panics on an unaddressable array
					addressable := reflect.New(v.Type()).Elem()
					addressable.Set(v)
					v = addressable
				}

				return value.BytesValue(v.Bytes()), nil
			}
			list := make([]value.Value, v.Len())
			elem := v.Type().Elem()
			sqlPointers := !inCollection && elem.Kind() == reflect.Pointer &&
				elem.Elem().PkgPath() == sqlPackagePath && elem.Implements(valuerType)
			var (
				hasNull  bool
				itemType types.Type
			)

			for i := range list {
				if sqlPointers && v.Index(i).IsNil() {
					hasNull = true

					continue
				}
				list[i], err = convertValue(v.Index(i).Interface(), true)
				if err != nil {
					return nil, xerrors.WithStackTrace(
						fmt.Errorf("cannot parse item #%d of slice %T: %w",
							i, x, err,
						),
					)
				}
				if sqlPointers && !types.Equal(list[i].Type(), types.Void{}) {
					itemType = list[i].Type()
				}
			}

			if hasNull {
				null := sqlNullPointerValue(reflect.Zero(elem))
				_, typed := null.Type().(types.Optional)
				if !typed && itemType != nil {
					null = value.NullValue(itemType)
				}
				for i, item := range list {
					switch {
					case item == nil || types.Equal(item.Type(), types.Void{}):
						list[i] = null
					case typed:
						list[i] = sqlNullPointerValue(v.Index(i))
					case types.Equal(item.Type(), itemType):
						list[i] = value.OptionalValue(item)
					default:
						return nil, xerrors.WithStackTrace(fmt.Errorf("inconsistent item types in %T: %w", x, errUnsupportedType))
					}
				}
			}

			return value.ListValue(list...), nil
		case reflect.Map:
			v := reflect.ValueOf(x)
			fields := make([]value.DictValueField, 0, len(v.MapKeys()))
			iter := v.MapRange()
			for iter.Next() {
				kk, err := convertValue(iter.Key().Interface(), true)
				if err != nil {
					return nil, fmt.Errorf("cannot parse %v map key: %w",
						iter.Key().Interface(), err,
					)
				}
				vv, err := convertValue(iter.Value().Interface(), true)
				if err != nil {
					return nil, fmt.Errorf("cannot parse %v map value: %w",
						iter.Value().Interface(), err,
					)
				}
				fields = append(fields, value.DictValueField{
					K: kk,
					V: vv,
				})
			}

			return value.DictValue(fields...), nil
		case reflect.Struct:
			v := reflect.ValueOf(x)

			fields := make([]value.StructValueField, v.NumField())

			for i := range fields {
				kk, has := v.Type().Field(i).Tag.Lookup("sql")
				if !has {
					return nil, xerrors.WithStackTrace(
						fmt.Errorf("cannot parse %q as key field of struct %T: %w",
							v.Type().Field(i).Name, x, errUnsupportedType,
						),
					)
				}
				vv, err := convertValue(v.Field(i).Interface(), inCollection)
				if err != nil {
					return nil, xerrors.WithStackTrace(
						fmt.Errorf("cannot parse %v as values of struct: %w",
							v.Field(i).Interface(), err,
						),
					)
				}

				fields[i] = value.StructValueField{
					Name: kk,
					V:    vv,
				}
			}

			return value.StructValue(fields...), nil
		default:
			return nil, xerrors.WithStackTrace(
				fmt.Errorf("%T: %w. Create issue for support new type %s",
					x, errUnsupportedType, supportNewTypeLink(x),
				),
			)
		}
	}
}

func supportNewTypeLink(x any) string {
	v := url.Values{}
	v.Add("labels", "enhancement,database/sql")
	v.Add("template", "02_FEATURE_REQUEST.md")
	v.Add("title", fmt.Sprintf("feat: Support new type `%T` in `database/sql` query args", x))

	return "https://github.com/ydb-platform/ydb-go-sdk/issues/new?" + v.Encode()
}

func toYdbParam(name string, value any) (*params.Parameter, error) {
	if nv, has := value.(driver.NamedValue); has {
		n, v := nv.Name, nv.Value
		if n != "" {
			name = n
		}
		value = v
	}

	if nv, ok := value.(params.NamedValue); ok {
		return params.Named(nv.Name(), nv.Value()), nil
	}

	v, err := toValue(value)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}
	if name == "" {
		return nil, xerrors.WithStackTrace(errUnnamedParam)
	}
	if name[0] != '$' {
		name = "$" + name
	}

	return params.Named(name, v), nil
}

func Params(args ...any) ([]*params.Parameter, error) {
	parameters := make([]*params.Parameter, 0, len(args))
	for i, arg := range args {
		var (
			newParam  *params.Parameter
			newParams []*params.Parameter
			err       error
		)
		switch x := arg.(type) {
		case driver.NamedValue:
			newParams, err = paramHandleNamedValue(x, i, len(args))
		case sql.NamedArg:
			if x.Name == "" {
				return nil, xerrors.WithStackTrace(errUnnamedParam)
			}
			newParam, err = toYdbParam(x.Name, x.Value)
			newParams = append(newParams, newParam)
		case *params.Params:
			if len(args) > 1 {
				return nil, xerrors.WithStackTrace(errMultipleQueryParameters)
			}
			parameters = *x
		case *params.Parameter:
			newParams = append(newParams, x)
		default:
			newParam, err = toYdbParam(fmt.Sprintf("$p%d", i), x)
			newParams = append(newParams, newParam)
		}
		if err != nil {
			return nil, xerrors.WithStackTrace(err)
		}
		parameters = append(parameters, newParams...)
	}
	sort.Slice(parameters, func(i, j int) bool {
		return parameters[i].Name() < parameters[j].Name()
	})

	return parameters, nil
}

func paramHandleNamedValue(arg driver.NamedValue, paramNumber, argsLen int) ([]*params.Parameter, error) {
	if arg.Name == "" {
		switch x := arg.Value.(type) {
		case *params.Params:
			if argsLen > 1 {
				return nil, xerrors.WithStackTrace(errMultipleQueryParameters)
			}

			return *x, nil
		case *params.Parameter:
			return []*params.Parameter{x}, nil
		default:
			arg.Name = fmt.Sprintf("$p%d", paramNumber)
			param, err := toYdbParam(arg.Name, arg.Value)
			if err != nil {
				return nil, xerrors.WithStackTrace(err)
			}

			return []*params.Parameter{param}, nil
		}
	} else {
		param, err := toYdbParam(arg.Name, arg.Value)
		if err != nil {
			return nil, xerrors.WithStackTrace(err)
		}

		return []*params.Parameter{param}, nil
	}
}
