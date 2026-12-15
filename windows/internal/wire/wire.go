package wire

import "encoding/json"

const MaxFrame = 1 << 20

type Request struct {
	Verb       string          `json:"verb"`
	Binding    string          `json:"binding,omitempty"`
	Session    string          `json:"session,omitempty"`
	Name       string          `json:"name,omitempty"`
	Mode       string          `json:"mode,omitempty"`
	State      string          `json:"state,omitempty"`
	Transcript string          `json:"transcript,omitempty"`
	Generation string          `json:"generation,omitempty"`
	ID         string          `json:"id,omitempty"`
	To         string          `json:"to,omitempty"`
	Body       string          `json:"body,omitempty"`
	Parent     string          `json:"parent,omitempty"`
	Attempt    string          `json:"attempt,omitempty"`
	Record     json.RawMessage `json:"record,omitempty"`
}
type Work struct {
	Session    string `json:"session"`
	Generation string `json:"generation"`
	Attempt    string `json:"attempt"`
	ID         string `json:"id"`
	Envelope   string `json:"envelope"`
}
type Response struct {
	Error string          `json:"error,omitempty"`
	Data  json.RawMessage `json:"data,omitempty"`
}

func Reply(v any, err error) Response {
	if err != nil {
		return Response{Error: err.Error()}
	}
	data, err := json.Marshal(v)
	if err != nil {
		return Response{Error: err.Error()}
	}
	return Response{Data: data}
}

// PeerRecord requires the native peer attribution and exact first envelope line.
// User text or assistant text containing a copied message is never proof.
func PeerRecord(data []byte, session, envelope string) bool {
	var r struct {
		Type    string `json:"type"`
		Session string `json:"sessionId"`
		Origin  struct {
			Kind string `json:"kind"`
		} `json:"origin"`
		Message struct {
			Content json.RawMessage `json:"content"`
		} `json:"message"`
		Attachment struct {
			Type   string `json:"type"`
			Prompt string `json:"prompt"`
			Origin struct {
				Kind string `json:"kind"`
			} `json:"origin"`
		} `json:"attachment"`
	}
	if json.Unmarshal(data, &r) != nil || r.Session != session {
		return false
	}
	header := firstLine(envelope)
	if r.Type == "attachment" {
		return r.Attachment.Type == "queued_command" && r.Attachment.Origin.Kind == "peer" && firstLine(r.Attachment.Prompt) == header
	}
	var content string
	if r.Type != "user" || r.Origin.Kind != "peer" || json.Unmarshal(r.Message.Content, &content) != nil {
		return false
	}
	const prefix = "Another Claude session sent a message:\n"
	return len(content) >= len(prefix) && content[:len(prefix)] == prefix && firstLine(content[len(prefix):]) == header
}
func firstLine(s string) string {
	for i, c := range s {
		if c == '\n' {
			return s[:i]
		}
	}
	return s
}
