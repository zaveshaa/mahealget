package transport

import (
	"encoding/json"
	"time"

	"mahealget/internal/domain"
)

const (
	TypeSnapshot = "snapshot"
	TypeCommand  = "command"
	TypeResult   = "result"
	TypeHello    = "hello"
)

type Packet struct {
	Type     string           `json:"type"`
	SentAt   time.Time        `json:"sent_at"`
	Seq      uint64           `json:"seq,omitempty"`
	Snapshot *domain.Snapshot `json:"snapshot,omitempty"`
	Command  string           `json:"command,omitempty"`
	Args     string           `json:"args,omitempty"`
	Message  string           `json:"message,omitempty"`
}

func Encode(p Packet) ([]byte, error) {
	return json.Marshal(p)
}

func Decode(data []byte) (Packet, error) {
	var p Packet
	err := json.Unmarshal(data, &p)
	return p, err
}
