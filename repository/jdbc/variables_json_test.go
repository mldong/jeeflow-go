package jdbc

import (
	"reflect"
	"testing"
)

func TestDecodeVariablesPreservesLargeIntegers(t *testing.T) {
	vars := decodeVariables([]byte(`{"ids":[9100000000000000101,2],"nested":{"small":3,"amount":12.5}}`))
	ids, ok := vars["ids"].([]interface{})
	if !ok || len(ids) != 2 {
		t.Fatalf("ids shape = %#v", vars["ids"])
	}
	if ids[0] != int64(9100000000000000101) {
		t.Fatalf("large id = %#v (%T)", ids[0], ids[0])
	}
	if ids[1] != float64(2) {
		t.Fatalf("small id type changed: %#v (%T)", ids[1], ids[1])
	}
	nested, _ := vars["nested"].(map[string]interface{})
	if !reflect.DeepEqual(nested, map[string]interface{}{"small": float64(3), "amount": 12.5}) {
		t.Fatalf("nested = %#v", nested)
	}
}
