// what flows over the wire
package models

import "encoding/json"

// message type distinguishes the kind of payload sending
type MessageType string

const (
	MessageTypeText     MessageType = "text"
	MessageTypePrintJob MessageType = "print_job"
	MessageTypeStatus   MessageType = "status"
	MessageTypeControl  MessageType = "control"
)

// Message -> envelope for eveythingm sent over the websocket
type Message struct {
	Type    MessageType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
}
