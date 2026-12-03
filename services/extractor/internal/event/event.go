// Package event defines the Kafka event envelope shared by all Nexus services
// and the payloads the extractor consumes and produces.
package event

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const SchemaVersion = 1

const (
	TypeTaskSubmitted     = "task.submitted"
	TypeDocumentExtracted = "document.extracted"
	TypeTaskDeadLettered  = "task.dead_lettered"
)

// Envelope matches app/events.py:make_envelope in the gateway.
type Envelope struct {
	EventID       string          `json:"event_id"`
	EventType     string          `json:"event_type"`
	SchemaVersion int             `json:"schema_version"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Data          json.RawMessage `json:"data"`
}

type TaskSubmitted struct {
	TaskID      string         `json:"task_id"`
	OwnerID     string         `json:"owner_id"`
	DocumentID  string         `json:"document_id"`
	S3Key       string         `json:"s3_key"`
	ContentType string         `json:"content_type"`
	Type        string         `json:"type"`
	Params      map[string]any `json:"params"`
}

type DocumentExtracted struct {
	TaskID      string         `json:"task_id"`
	OwnerID     string         `json:"owner_id"`
	DocumentID  string         `json:"document_id"`
	Type        string         `json:"type"`
	Params      map[string]any `json:"params"`
	TextKey     string         `json:"text_key"`
	ChunksKey   string         `json:"chunks_key"`
	NumChunks   int            `json:"num_chunks"`
	NumPages    int            `json:"num_pages"`
	NumChars    int            `json:"num_chars"`
	ExtractorMS int64          `json:"extractor_ms"`
}

type DeadLettered struct {
	TaskID        string          `json:"task_id,omitempty"`
	Stage         string          `json:"stage"`
	Reason        string          `json:"reason"`
	Attempts      int             `json:"attempts"`
	OriginalEvent json.RawMessage `json:"original_event"`
}

// Parse decodes and validates an envelope.
func Parse(raw []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return env, fmt.Errorf("decode envelope: %w", err)
	}
	switch {
	case env.EventID == "":
		return env, errors.New("envelope missing event_id")
	case env.EventType == "":
		return env, errors.New("envelope missing event_type")
	case env.SchemaVersion != SchemaVersion:
		return env, fmt.Errorf("unsupported schema_version %d", env.SchemaVersion)
	case len(env.Data) == 0:
		return env, errors.New("envelope missing data")
	}
	return env, nil
}

// DecodeTaskSubmitted decodes and validates a task.submitted payload.
func DecodeTaskSubmitted(env Envelope) (TaskSubmitted, error) {
	var t TaskSubmitted
	if err := json.Unmarshal(env.Data, &t); err != nil {
		return t, fmt.Errorf("decode task.submitted: %w", err)
	}
	for name, v := range map[string]string{
		"task_id": t.TaskID, "owner_id": t.OwnerID, "document_id": t.DocumentID,
		"s3_key": t.S3Key, "content_type": t.ContentType, "type": t.Type,
	} {
		if v == "" {
			return t, fmt.Errorf("task.submitted missing %s", name)
		}
	}
	return t, nil
}

// New builds an envelope with a fresh event id.
func New(eventType string, data any, now time.Time) ([]byte, string, error) {
	payload, err := json.Marshal(data)
	if err != nil {
		return nil, "", err
	}
	id := NewUUID()
	raw, err := json.Marshal(Envelope{
		EventID: id, EventType: eventType, SchemaVersion: SchemaVersion,
		OccurredAt: now.UTC(), Data: payload,
	})
	return raw, id, err
}

// NewUUID returns a random RFC 4122 version-4 UUID.
func NewUUID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err) // crypto/rand failing means the OS is broken
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}
