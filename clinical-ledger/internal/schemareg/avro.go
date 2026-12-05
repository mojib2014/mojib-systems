package schemareg

import (
	"fmt"
	"sync"

	"github.com/hamba/avro/v2"
)

var schemaCache sync.Map // schema text -> avro.Schema

func parsed(schema string) (avro.Schema, error) {
	if v, ok := schemaCache.Load(schema); ok {
		return v.(avro.Schema), nil
	}
	s, err := avro.Parse(schema)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}
	schemaCache.Store(schema, s)
	return s, nil
}

// Marshal encodes v using schema.
func Marshal(schema string, v any) ([]byte, error) {
	s, err := parsed(schema)
	if err != nil {
		return nil, err
	}
	return avro.Marshal(s, v)
}

// UnmarshalMap decodes data into a generic map using the writer schema. Using a
// map keeps old writer schemas readable while the application moves to a newer
// reader shape via an explicit upcaster.
func UnmarshalMap(schema string, data []byte) (map[string]any, error) {
	s, err := parsed(schema)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := avro.Unmarshal(s, data, &m); err != nil {
		return nil, fmt.Errorf("decode avro payload: %w", err)
	}
	return m, nil
}
