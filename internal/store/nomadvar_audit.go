package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/hashicorp/nomad/api"
)

// NomadVarAuditStore stores one immutable event in each Nomad Variable under
// the audit prefix. It deliberately does not share the mutable status keyspace.
type NomadVarAuditStore struct {
	vars      NomadAuditVarsAPI
	namespace string
	prefix    string
}

func NewNomadVarAuditStore(client *api.Client, namespace, prefix string) *NomadVarAuditStore {
	var vars NomadAuditVarsAPI
	if client != nil {
		vars = client.Variables()
	}
	return NewNomadVarAuditStoreWithAPI(vars, namespace, prefix)
}

// NomadAuditVarsAPI is the subset of Nomad Variables methods used by the audit store.
// CheckedUpdate with ModifyIndex zero makes each event key create-only.
type NomadAuditVarsAPI interface {
	Read(path string, q *api.QueryOptions) (*api.Variable, *api.QueryMeta, error)
	CheckedUpdate(v *api.Variable, q *api.WriteOptions) (*api.Variable, *api.WriteMeta, error)
	PrefixList(prefix string, q *api.QueryOptions) ([]*api.VariableMetadata, *api.QueryMeta, error)
}

func NewNomadVarAuditStoreWithAPI(vars NomadAuditVarsAPI, namespace, prefix string) *NomadVarAuditStore {
	if namespace == "" {
		namespace = "default"
	}
	prefix = strings.Trim(prefix, "/")
	if prefix == "" {
		prefix = "tug/audit"
	}
	return &NomadVarAuditStore{vars: vars, namespace: namespace, prefix: prefix}
}

func (n *NomadVarAuditStore) path(event AuditEvent) string {
	return n.prefix + "/" + auditKey(event)
}

func (n *NomadVarAuditStore) AppendAudit(ctx context.Context, event AuditEvent) error {
	event, err := normalizeAuditEvent(event)
	if err != nil {
		return err
	}
	if n.vars == nil {
		return errors.New("nomad audit store is not configured")
	}
	path := n.path(event)
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal audit event: %w", err)
	}
	variable := &api.Variable{
		Namespace: n.namespace,
		Path:      path,
		Items:     api.VariableItems{"event": string(payload)},
	}
	if _, _, err := n.vars.CheckedUpdate(variable, &api.WriteOptions{Namespace: n.namespace}); err != nil {
		var conflict api.ErrCASConflict
		if errors.As(err, &conflict) {
			return errors.New("audit event ID already exists")
		}
		return fmt.Errorf("nomad variable audit append %s: %w", path, err)
	}
	return nil
}

func (n *NomadVarAuditStore) ListAudit(ctx context.Context, before time.Time, limit int, visible func(AuditEvent) bool) ([]AuditEvent, error) {
	if n.vars == nil {
		return nil, errors.New("nomad audit store is not configured")
	}
	metas, _, err := n.vars.PrefixList(n.prefix+"/", &api.QueryOptions{Namespace: n.namespace})
	if err != nil {
		return nil, fmt.Errorf("nomad variable audit list %s: %w", n.prefix, err)
	}
	events := make([]AuditEvent, 0, len(metas))
	for _, meta := range metas {
		if meta == nil {
			continue
		}
		variable, _, err := n.vars.Read(meta.Path, &api.QueryOptions{Namespace: n.namespace})
		if err != nil {
			if isNotFoundAuditErr(err) {
				continue
			}
			return nil, fmt.Errorf("nomad variable audit read %s: %w", meta.Path, err)
		}
		if variable == nil || variable.Items == nil || variable.Items["event"] == "" {
			continue
		}
		var event AuditEvent
		if err := json.Unmarshal([]byte(variable.Items["event"]), &event); err != nil {
			return nil, fmt.Errorf("decode audit event %s: %w", meta.Path, err)
		}
		events = append(events, event)
	}
	return sortAuditEvents(events, before, limit, visible), nil
}

func isNotFoundAuditErr(err error) bool {
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "not found") || strings.Contains(message, "404")
}
