package dalgo2databricks

import (
	"bytes"
	"context"
	jsonv1 "encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

type jsonCompatTransport func(*http.Request) (*http.Response, error)

func (f jsonCompatTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestTransportJSONLegacyCompatibility(t *testing.T) {
	// Later polls intentionally omit nested fields. null must not erase the
	// string ID, and case variants/duplicate fields retain legacy matching.
	responses := []string{
		`{"statement_id":"stmt-json","status":{"state":"PENDING"},"manifest":{"schema":{"columns":[{"name":"text","type_name":"STRING","position":0},{"name":"number","type_name":"DOUBLE","position":1},{"name":"empty","type_name":"STRING","position":2}]}},"result":{"row_count":1}}`,
		"{\"statement_id\":null,\"STATUS\":{\"state\":\"RUNNING\"},\"manifest\":{\"total_row_count\":2},\"result\":{\"data_array\":[[\"<>&\u2028\u2029\xff\",9007199254740993,null]]}}",
		`{"status":{"state":"ignored","state":"RUNNING","State":"SUCCEEDED"},"result":{"next_chunk_index":1},"unknown":true}`,
		`{"data_array":[[true,1.25,""]],"next_chunk_index":null}`,
	}
	var legacy statementResponse
	for _, data := range responses[:3] {
		if err := jsonv1.Unmarshal([]byte(data), &legacy); err != nil {
			t.Fatal(err)
		}
	}
	var chunk statementResult
	if err := jsonv1.Unmarshal([]byte(responses[3]), &chunk); err != nil {
		t.Fatal(err)
	}
	legacyRows := append(legacy.Result.DataArray, chunk.DataArray...)
	want := &Result{Columns: []Column{
		{Name: "text", Type: "STRING", Position: 0},
		{Name: "number", Type: "DOUBLE", Position: 1},
		{Name: "empty", Type: "STRING", Position: 2},
	}}
	for _, cells := range legacyRows {
		row := Row{}
		for i, column := range want.Columns {
			if cells[i] == nil {
				row[column.Name] = nil
				continue
			}
			value := fmt.Sprint(cells[i])
			row[column.Name] = &value
		}
		want.Rows = append(want.Rows, row)
	}
	for _, tt := range []struct {
		name    string
		sql     string
		params  []statementParameter
		catalog string
		schema  string
	}{
		{name: "omitted parameters", sql: "SELECT 1"},
		{name: "empty parameters", sql: "SELECT 1", params: []statementParameter{}},
		{name: "special text", sql: "SELECT '<>&\u2028\u2029\xff'", params: []statementParameter{{Name: "p", Value: "<>&\u2028\u2029\xff"}, {Name: "typed", Value: "0", Type: "INT"}}, catalog: "main", schema: "analytics"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			opts := validTestOptions()
			opts.Catalog, opts.Schema, opts.ImmediatePolling = tt.catalog, tt.schema, true
			c, err := New("https://fixture.databricks.com", opts)
			if err != nil {
				t.Fatal(err)
			}
			expectedBody, err := jsonv1.Marshal(statementRequest{
				Statement: tt.sql, WarehouseID: "wh-12345", Catalog: tt.catalog, Schema: tt.schema, Parameters: tt.params,
				Disposition: "INLINE", Format: "JSON_ARRAY", WaitTimeout: "30s", OnWaitTimeout: "CONTINUE",
			})
			if err != nil {
				t.Fatal(err)
			}
			paths := []string{"/api/2.0/sql/statements", "/api/2.0/sql/statements/stmt-json", "/api/2.0/sql/statements/stmt-json", "/api/2.0/sql/statements/stmt-json/result/chunks/1"}
			calls := 0
			c.transport = jsonCompatTransport(func(r *http.Request) (*http.Response, error) {
				if calls >= len(responses) {
					return nil, fmt.Errorf("unexpected request: %s", r.URL.Path)
				}
				index := calls
				calls++
				if r.URL.Path != paths[index] {
					t.Errorf("request path changed: got %s, want %s", r.URL.Path, paths[index])
				}
				if index == 0 {
					body, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					if r.Method != http.MethodPost || !bytes.Equal(body, expectedBody) {
						t.Errorf("request bytes changed: got %s, want %s", body, expectedBody)
					}
				} else if r.Method != http.MethodGet {
					t.Errorf("poll/chunk method changed: %s", r.Method)
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(responses[index]))}, nil
			})
			o, err := c.begin(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer o.finish()
			got, err := c.execute(o, plan{sql: tt.sql, parameters: tt.params})
			if err != nil {
				t.Fatal(err)
			}
			if calls != len(responses) {
				t.Fatalf("got %d requests, want %d", calls, len(responses))
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("legacy response merge/cells changed: got %#v, want %#v", got, want)
			}
		})
	}
}
