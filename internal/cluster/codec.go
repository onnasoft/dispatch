// Package cluster une el estado de la FSM con Raft: codificación de comandos en
// el log, adaptador raft.FSM, y nodo con arranque, propuesta y cierre.
package cluster

import (
	"encoding/json"
	"fmt"

	"github.com/onnasoft/dispatch/internal/fsm"
)

// envelope etiqueta cada comando con su tipo, para decodificarlo sin ambigüedad
// en cualquier nodo y en cualquier versión que conozca el tipo.
type envelope struct {
	Type string          `json:"t"`
	Body json.RawMessage `json:"b"`
}

// encodeCommand serializa un comando para el log de Raft.
func encodeCommand(c fsm.Command) ([]byte, error) {
	var name string
	switch c.(type) {
	case fsm.CreateJob:
		name = "CreateJob"
	case fsm.ClaimJob:
		name = "ClaimJob"
	case fsm.RenewLease:
		name = "RenewLease"
	case fsm.ExpireLease:
		name = "ExpireLease"
	case fsm.CompleteJob:
		name = "CompleteJob"
	case fsm.RetryJob:
		name = "RetryJob"
	case fsm.FailJob:
		name = "FailJob"
	case fsm.CancelJob:
		name = "CancelJob"
	case fsm.PurgeKeys:
		name = "PurgeKeys"
	case fsm.RegisterMember:
		name = "RegisterMember"
	case fsm.RevokeAdmin:
		name = "RevokeAdmin"
	default:
		return nil, fmt.Errorf("%w: tipo %T", fsm.ErrInvalidCommand, c)
	}
	body, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	return json.Marshal(envelope{Type: name, Body: body})
}

// decodeCommand reconstruye un comando desde los bytes del log.
func decodeCommand(b []byte) (fsm.Command, error) {
	var e envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, fmt.Errorf("%w: sobre: %v", fsm.ErrInvalidCommand, err)
	}
	switch e.Type {
	case "CreateJob":
		return decodeAs[fsm.CreateJob](e.Body)
	case "ClaimJob":
		return decodeAs[fsm.ClaimJob](e.Body)
	case "RenewLease":
		return decodeAs[fsm.RenewLease](e.Body)
	case "ExpireLease":
		return decodeAs[fsm.ExpireLease](e.Body)
	case "CompleteJob":
		return decodeAs[fsm.CompleteJob](e.Body)
	case "RetryJob":
		return decodeAs[fsm.RetryJob](e.Body)
	case "FailJob":
		return decodeAs[fsm.FailJob](e.Body)
	case "CancelJob":
		return decodeAs[fsm.CancelJob](e.Body)
	case "PurgeKeys":
		return decodeAs[fsm.PurgeKeys](e.Body)
	case "RegisterMember":
		return decodeAs[fsm.RegisterMember](e.Body)
	case "RevokeAdmin":
		return decodeAs[fsm.RevokeAdmin](e.Body)
	}
	return nil, fmt.Errorf("%w: comando %q", fsm.ErrInvalidCommand, e.Type)
}

func decodeAs[T fsm.Command](body json.RawMessage) (fsm.Command, error) {
	var v T
	if err := json.Unmarshal(body, &v); err != nil {
		return nil, fmt.Errorf("%w: %v", fsm.ErrInvalidCommand, err)
	}
	return v, nil
}
