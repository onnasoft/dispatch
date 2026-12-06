package fsm

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
)

// snapshotVersion identifica el formato de snapshot. Cambiarlo exige migración.
const snapshotVersion = 1

// snapshotDoc es la forma serializada del estado. Los mapas se exportan como
// listas ordenadas por ID, así que la codificación es determinista.
type snapshotDoc struct {
	Version int              `json:"version"`
	Jobs    []Job            `json:"jobs"`
	Keys    []snapshotKey    `json:"keys"`
	Members []snapshotMember `json:"members,omitempty"`
	Revoked []string         `json:"revoked_admins,omitempty"`
}

type snapshotMember struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"http_addr"`
}

type snapshotKey struct {
	Key   string   `json:"key"`
	Entry keyEntry `json:"entry"`
}

// EncodeSnapshot serializa el estado completo. Debe llamarse desde la goroutine
// que aplica comandos, para capturar una vista consistente. Dos estados iguales
// producen los mismos bytes.
func (s *State) EncodeSnapshot() ([]byte, error) {
	jobIDs := make([]string, 0, len(s.jobs))
	for id := range s.jobs {
		jobIDs = append(jobIDs, id)
	}
	sort.Strings(jobIDs)

	keys := make([]string, 0, len(s.keys))
	for k := range s.keys {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	doc := snapshotDoc{
		Version: snapshotVersion,
		Jobs:    make([]Job, 0, len(jobIDs)),
		Keys:    make([]snapshotKey, 0, len(keys)),
	}
	for _, id := range jobIDs {
		doc.Jobs = append(doc.Jobs, *s.jobs[id])
	}
	for _, k := range keys {
		doc.Keys = append(doc.Keys, snapshotKey{Key: k, Entry: s.keys[k]})
	}
	memberIDs := make([]string, 0, len(s.members))
	for id := range s.members {
		memberIDs = append(memberIDs, id)
	}
	sort.Strings(memberIDs)
	for _, id := range memberIDs {
		doc.Members = append(doc.Members, snapshotMember{ID: id, HTTPAddr: s.members[id]})
	}
	doc.Revoked = s.RevokedAdmins()
	return json.Marshal(doc)
}

// DecodeSnapshot reconstruye un estado desde los bytes de EncodeSnapshot. Rechaza
// versiones desconocidas, duplicados y datos que incumplen los invariantes.
func DecodeSnapshot(b []byte) (*State, error) {
	var doc snapshotDoc
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	if doc.Version != snapshotVersion {
		return nil, fmt.Errorf("snapshot: versión %d no soportada", doc.Version)
	}

	s := NewState()
	for i := range doc.Jobs {
		j := doc.Jobs[i]
		if _, dup := s.jobs[j.ID]; dup {
			return nil, fmt.Errorf("snapshot: trabajo duplicado %q", j.ID)
		}
		s.jobs[j.ID] = &j
	}
	for _, k := range doc.Keys {
		if _, dup := s.keys[k.Key]; dup {
			return nil, fmt.Errorf("snapshot: clave de idempotencia duplicada %q", k.Key)
		}
		s.keys[k.Key] = k.Entry
	}
	for _, m := range doc.Members {
		if _, dup := s.members[m.ID]; dup {
			return nil, fmt.Errorf("snapshot: miembro duplicado %q", m.ID)
		}
		if err := s.registerMember(RegisterMember{ID: m.ID, HTTPAddr: m.HTTPAddr}); err != nil {
			return nil, fmt.Errorf("snapshot: %w", err)
		}
	}
	for _, serial := range doc.Revoked {
		if err := s.revokeAdmin(RevokeAdmin{Serial: serial}); err != nil {
			return nil, fmt.Errorf("snapshot: %w", err)
		}
	}
	if err := s.CheckInvariants(); err != nil {
		return nil, fmt.Errorf("snapshot: %w", err)
	}
	return s, nil
}

// Restore lee un snapshot completo desde r y devuelve el estado reconstruido.
func Restore(r io.Reader) (*State, error) {
	b, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("snapshot: leer: %w", err)
	}
	return DecodeSnapshot(b)
}
