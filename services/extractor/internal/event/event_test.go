package event

import (
	"encoding/json"
	"regexp"
	"testing"
	"time"
)

// Exactly what the Python gateway produces (app/events.py), including its timestamp format.
const gatewayEvent = `{"event_id":"6f1c2b9e-1d2a-4f8e-9a51-1b0c7a7e2f10","event_type":"task.submitted",
"schema_version":1,"occurred_at":"2026-12-03T09:39:46.359449+00:00",
"data":{"task_id":"a1","owner_id":"u1","document_id":"d1","s3_key":"documents/u1/d1/original",
"content_type":"application/pdf","type":"qa","params":{"question":"what?"}}}`

func TestParsesGatewayEnvelope(t *testing.T) {
	env, err := Parse([]byte(gatewayEvent))
	if err != nil {
		t.Fatal(err)
	}
	ts, err := DecodeTaskSubmitted(env)
	if err != nil {
		t.Fatal(err)
	}
	if ts.Params["question"] != "what?" || env.OccurredAt.Year() != 2026 {
		t.Fatalf("decoded %+v", ts)
	}
}

func TestRejectsBadEnvelopes(t *testing.T) {
	for name, raw := range map[string]string{
		"not json":       `{`,
		"no id":          `{"event_type":"x","schema_version":1,"data":{}}`,
		"future version": `{"event_id":"a","event_type":"x","schema_version":2,"data":{}}`,
		"no data":        `{"event_id":"a","event_type":"x","schema_version":1}`,
	} {
		if _, err := Parse([]byte(raw)); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestRejectsIncompleteTaskSubmitted(t *testing.T) {
	env := Envelope{EventID: "e", EventType: TypeTaskSubmitted, SchemaVersion: 1,
		Data: json.RawMessage(`{"task_id":"t1"}`)}
	if _, err := DecodeTaskSubmitted(env); err == nil {
		t.Fatal("expected validation error")
	}
}

func TestNewRoundTripsAndUUIDIsV4(t *testing.T) {
	raw, id, err := New(TypeDocumentExtracted, DocumentExtracted{TaskID: "t1"}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(id) {
		t.Fatalf("not a v4 uuid: %s", id)
	}
	env, err := Parse(raw)
	if err != nil || env.EventID != id || env.EventType != TypeDocumentExtracted {
		t.Fatalf("round trip failed: %+v %v", env, err)
	}
}
