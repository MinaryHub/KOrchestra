package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/knoxxr/bangdb"
)

// TwinEntity represents a single persistent equipment/part entity shared across all departments.
type TwinEntity struct {
	UID         string                         `json:"uid"`
	ProjectID   int64                          `json:"project_id"`
	Kind        string                         `json:"kind"`
	DisplayName string                         `json:"display_name"`
	Status      string                         `json:"status"`
	CreatedSeq  int64                          `json:"created_seq"`
	UpdatedSeq  int64                          `json:"updated_seq"`
	Layers      map[string]TwinLayerSnapshot   `json:"layers"`
	Relations   []TwinRelation                 `json:"relations,omitempty"`
}

// TwinLayerSnapshot is one department's overlay data on a shared entity.
type TwinLayerSnapshot struct {
	Layer       string          `json:"layer"`
	OwnerDeptID int64           `json:"owner_dept_id"`
	Rev         int             `json:"rev"`
	Data        json.RawMessage `json:"data"`
	UpdatedBy   int64           `json:"updated_by"`
	UpdatedSeq  int64           `json:"updated_seq"`
}

// TwinRelation represents a cross-disciplinary directed link (mounted_on, wired_to, driven_by, ...).
type TwinRelation struct {
	SrcUID  string          `json:"src_uid"`
	RelType string          `json:"rel_type"`
	DstUID  string          `json:"dst_uid"`
	Layer   string          `json:"layer"`
	Meta    json.RawMessage `json:"meta"`
}

// TwinPatchEvent is a monotonically ordered delta emitted into twin_patches_ts and SSE SyncBus.
type TwinPatchEvent struct {
	TS        int64           `json:"ts"`
	Seq       int64           `json:"seq"`
	ProjectID int64           `json:"project_id"`
	EntityUID string          `json:"entity_uid"`
	Layer     string          `json:"layer"`
	Op        string          `json:"op"`
	ActorID   int64           `json:"actor_id"`
	PatchJSON json.RawMessage `json:"patch_json"`
}

// UnwiredDevice identifies an active mechanical actuator/sensor lacking an electrical overlay layer.
type UnwiredDevice struct {
	UID         string          `json:"uid"`
	Kind        string          `json:"kind"`
	DisplayName string          `json:"display_name"`
	MechData    json.RawMessage `json:"mech_data"`
	UpdatedSeq  int64           `json:"updated_seq"`
}

// GraphHit is one node reached by BangDB's graph_walk over twin_relations.
type GraphHit struct {
	UID         string `json:"uid"`
	Depth       int    `json:"depth"`
	Kind        string `json:"kind"`
	DisplayName string `json:"display_name"`
	Status      string `json:"status"`
}

// Checkpoint records an immutable seq milestone without copying any files.
type Checkpoint struct {
	ID        int64  `json:"id"`
	ProjectID int64  `json:"project_id"`
	Name      string `json:"name"`
	Seq       int64  `json:"seq"`
	Note      string `json:"note"`
	CreatedBy int64  `json:"created_by"`
	CreatedAt int64  `json:"created_at"`
}

// PatchLayerRequest describes a zero-copy department overlay write.
type PatchLayerRequest struct {
	ProjectID   int64          `json:"project_id"`
	EntityUID   string         `json:"entity_uid"`
	Kind        string         `json:"kind,omitempty"`
	DisplayName string         `json:"display_name,omitempty"`
	DeptCode    string         `json:"dept_code"`
	Layer       string         `json:"layer"`
	ActorID     int64          `json:"actor_id"`
	Patch       map[string]any `json:"patch"`
}

func (s *Store) verifyDeptLayerAccess(ctx context.Context, tx *bangdb.Tx, deptCode, layer string) (int64, error) {
	var deptID int64
	var ownedRaw any
	err := tx.QueryRow(`SELECT id, owned_layer FROM departments WHERE code = ?`, deptCode).Scan(&deptID, &ownedRaw)
	if err != nil {
		return 0, fmt.Errorf("unknown department %q: %w", deptCode, err)
	}
	if anyString(ownedRaw) != layer {
		return 0, fmt.Errorf("%w: dept=%s cannot write layer=%s", ErrForbiddenLayer, deptCode, layer)
	}
	return deptID, nil
}

func nextProjectSeq(ctx context.Context, tx *bangdb.Tx, projectID int64) (int64, error) {
	if _, err := tx.ExecContext(ctx, `UPDATE projects SET latest_seq = latest_seq + 1 WHERE id = ?`, projectID); err != nil {
		return 0, err
	}
	var seq int64
	if err := tx.QueryRow(`SELECT latest_seq FROM projects WHERE id = ?`, projectID).Scan(&seq); err != nil {
		return 0, err
	}
	return seq, nil
}

// PatchLayer creates (if needed) or merges a department's overlay layer on a shared TwinEntity.
// Other departments' layers on the same entity are never touched or copied.
func (s *Store) PatchLayer(ctx context.Context, req PatchLayerRequest) (*TwinPatchEvent, error) {
	if req.EntityUID == "" || req.Layer == "" || req.DeptCode == "" {
		return nil, fmt.Errorf("entity_uid, layer, and dept_code are required")
	}
	var ev TwinPatchEvent
	ts := nowMillis()

	err := s.db.Update(func(tx *bangdb.Tx) error {
		deptID, err := s.verifyDeptLayerAccess(ctx, tx, req.DeptCode, req.Layer)
		if err != nil {
			return err
		}
		actorID := req.ActorID
		if actorID == 0 {
			if err := tx.QueryRow(`SELECT id FROM members WHERE dept_id = ? AND active = 1 ORDER BY id LIMIT 1`, deptID).Scan(&actorID); err != nil {
				return fmt.Errorf("resolve actor for %s: %w", req.DeptCode, err)
			}
		}

		seq, err := nextProjectSeq(ctx, tx, req.ProjectID)
		if err != nil {
			return err
		}

		// Ensure shared entity exists (or update display_name/seq if already present).
		var existingKind string
		var entityExists bool
		if err := tx.QueryRow(`SELECT kind FROM twin_entities WHERE uid = ?`, req.EntityUID).Scan(&existingKind); err == nil {
			entityExists = true
		}

		op := "patch"
		if !entityExists {
			kind := req.Kind
			if kind == "" {
				kind = "component"
			}
			name := req.DisplayName
			if name == "" {
				name = req.EntityUID
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO twin_entities (uid, project_id, kind, display_name, status, created_seq, updated_seq)
				 VALUES (?, ?, ?, ?, 'active', ?, ?)`,
				req.EntityUID, req.ProjectID, kind, name, seq, seq,
			); err != nil {
				return fmt.Errorf("insert twin_entity: %w", err)
			}
			op = "upsert"
		} else {
			if req.DisplayName != "" {
				if _, err := tx.ExecContext(ctx,
					`UPDATE twin_entities SET display_name = ?, updated_seq = ? WHERE uid = ?`,
					req.DisplayName, seq, req.EntityUID,
				); err != nil {
					return err
				}
			} else {
				if _, err := tx.ExecContext(ctx,
					`UPDATE twin_entities SET updated_seq = ? WHERE uid = ?`, seq, req.EntityUID,
				); err != nil {
					return err
				}
			}
		}

		// Merge incoming JSON keys into existing layer JSON (shallow merge preserves untouched keys).
		merged := make(map[string]any)
		var existingData string
		var existingRev int
		if err := tx.QueryRow(
			`SELECT data, rev FROM twin_layers WHERE entity_uid = ? AND layer = ?`,
			req.EntityUID, req.Layer,
		).Scan(&existingData, &existingRev); err == nil {
			_ = json.Unmarshal([]byte(existingData), &merged)
		}
		for k, v := range req.Patch {
			merged[k] = v
		}
		mergedBytes, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		patchBytes, err := json.Marshal(req.Patch)
		if err != nil {
			return err
		}

		if existingRev == 0 {
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO twin_layers (entity_uid, layer, owner_dept_id, rev, data, updated_by, updated_seq)
				 VALUES (?, ?, ?, 1, ?, ?, ?)`,
				req.EntityUID, req.Layer, deptID, string(mergedBytes), actorID, seq,
			); err != nil {
				return fmt.Errorf("insert twin_layer: %w", err)
			}
		} else {
			if _, err := tx.ExecContext(ctx,
				`UPDATE twin_layers SET rev = rev + 1, data = ?, updated_by = ?, updated_seq = ?
				  WHERE entity_uid = ? AND layer = ?`,
				string(mergedBytes), actorID, seq, req.EntityUID, req.Layer,
			); err != nil {
				return fmt.Errorf("update twin_layer: %w", err)
			}
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twin_patches_ts (ts, seq, project_id, entity_uid, layer, op, actor_id, patch_json)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			ts, seq, req.ProjectID, req.EntityUID, req.Layer, op, actorID, string(patchBytes),
		); err != nil {
			return fmt.Errorf("record twin_patches_ts: %w", err)
		}

		ev = TwinPatchEvent{
			TS:        ts,
			Seq:       seq,
			ProjectID: req.ProjectID,
			EntityUID: req.EntityUID,
			Layer:     req.Layer,
			Op:        op,
			ActorID:   actorID,
			PatchJSON: patchBytes,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ev, nil
}

// LinkRelation creates or updates a typed relation between two shared entities (e.g. wired_to, mounted_on).
func (s *Store) LinkRelation(ctx context.Context, projectID int64, deptCode, layer, srcUID, relType, dstUID string, meta map[string]any) (*TwinPatchEvent, error) {
	var ev TwinPatchEvent
	ts := nowMillis()
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	if len(metaBytes) == 0 || string(metaBytes) == "null" {
		metaBytes = []byte("{}")
	}

	err = s.db.Update(func(tx *bangdb.Tx) error {
		deptID, err := s.verifyDeptLayerAccess(ctx, tx, deptCode, layer)
		if err != nil {
			return err
		}
		var actorID int64
		if err := tx.QueryRow(`SELECT id FROM members WHERE dept_id = ? AND active = 1 ORDER BY id LIMIT 1`, deptID).Scan(&actorID); err != nil {
			return err
		}
		seq, err := nextProjectSeq(ctx, tx, projectID)
		if err != nil {
			return err
		}

		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twin_relations (src_uid, rel_type, dst_uid, layer, meta)
			 VALUES (?, ?, ?, ?, ?)
			 ON CONFLICT (src_uid, rel_type, dst_uid) DO UPDATE SET meta = excluded.meta, layer = excluded.layer`,
			srcUID, relType, dstUID, layer, string(metaBytes),
		); err != nil {
			return fmt.Errorf("upsert twin_relation: %w", err)
		}

		patchBytes, _ := json.Marshal(map[string]any{
			"src_uid":  srcUID,
			"rel_type": relType,
			"dst_uid":  dstUID,
			"meta":     json.RawMessage(metaBytes),
		})
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twin_patches_ts (ts, seq, project_id, entity_uid, layer, op, actor_id, patch_json)
			 VALUES (?, ?, ?, ?, ?, 'relation', ?, ?)`,
			ts, seq, projectID, srcUID, layer, actorID, string(patchBytes),
		); err != nil {
			return err
		}

		ev = TwinPatchEvent{
			TS:        ts,
			Seq:       seq,
			ProjectID: projectID,
			EntityUID: srcUID,
			Layer:     layer,
			Op:        "relation",
			ActorID:   actorID,
			PatchJSON: patchBytes,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ev, nil
}

// OrphanEntity marks an entity as 'orphaned' instead of hard-deleting it so that
// electrical wiring, PLC logic, and simulation layers remain intact for safe Re-bind.
func (s *Store) OrphanEntity(ctx context.Context, projectID int64, deptCode, entityUID, reason string) (*TwinPatchEvent, error) {
	var ev TwinPatchEvent
	ts := nowMillis()

	err := s.db.Update(func(tx *bangdb.Tx) error {
		deptID, err := s.verifyDeptLayerAccess(ctx, tx, deptCode, "mech")
		if err != nil {
			return err
		}
		var actorID int64
		if err := tx.QueryRow(`SELECT id FROM members WHERE dept_id = ? AND active = 1 ORDER BY id LIMIT 1`, deptID).Scan(&actorID); err != nil {
			return err
		}
		seq, err := nextProjectSeq(ctx, tx, projectID)
		if err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx,
			`UPDATE twin_entities SET status = 'orphaned', updated_seq = ? WHERE uid = ? AND project_id = ?`,
			seq, entityUID, projectID,
		)
		if err != nil {
			return err
		}
		if res.RowsAffected == 0 {
			return ErrNotFound
		}
		patchBytes, _ := json.Marshal(map[string]any{"status": "orphaned", "reason": reason})
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twin_patches_ts (ts, seq, project_id, entity_uid, layer, op, actor_id, patch_json)
			 VALUES (?, ?, ?, ?, 'mech', 'orphan', ?, ?)`,
			ts, seq, projectID, entityUID, actorID, string(patchBytes),
		); err != nil {
			return err
		}
		ev = TwinPatchEvent{
			TS:        ts,
			Seq:       seq,
			ProjectID: projectID,
			EntityUID: entityUID,
			Layer:     "mech",
			Op:        "orphan",
			ActorID:   actorID,
			PatchJSON: patchBytes,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ev, nil
}

// RebindEntity transfers specified non-mechanical layers (e.g. elec, ctrl, sim, doc)
// and outgoing/incoming relations from an orphaned entity to a replacement active entity.
func (s *Store) RebindEntity(ctx context.Context, projectID int64, deptCode, fromUID, toUID string, layers []string) (*TwinPatchEvent, error) {
	var ev TwinPatchEvent
	ts := nowMillis()

	err := s.db.Update(func(tx *bangdb.Tx) error {
		var deptID int64
		if err := tx.QueryRow(`SELECT id FROM departments WHERE code = ?`, deptCode).Scan(&deptID); err != nil {
			return err
		}
		var actorID int64
		if err := tx.QueryRow(`SELECT id FROM members WHERE dept_id = ? AND active = 1 ORDER BY id LIMIT 1`, deptID).Scan(&actorID); err != nil {
			return err
		}
		var toStatus string
		if err := tx.QueryRow(`SELECT status FROM twin_entities WHERE uid = ? AND project_id = ?`, toUID, projectID).Scan(&toStatus); err != nil {
			return fmt.Errorf("target entity %s: %w", toUID, err)
		}
		if toStatus != "active" {
			return fmt.Errorf("target entity %s is not active (status=%s)", toUID, toStatus)
		}

		seq, err := nextProjectSeq(ctx, tx, projectID)
		if err != nil {
			return err
		}

		for _, layer := range layers {
			var ownerDeptID int64
			var rev int
			var data string
			err := tx.QueryRow(
				`SELECT owner_dept_id, rev, data FROM twin_layers WHERE entity_uid = ? AND layer = ?`,
				fromUID, layer,
			).Scan(&ownerDeptID, &rev, &data)
			if err != nil {
				continue // layer didn't exist on old entity
			}
			if _, err := tx.ExecContext(ctx,
				`INSERT INTO twin_layers (entity_uid, layer, owner_dept_id, rev, data, updated_by, updated_seq)
				 VALUES (?, ?, ?, ?, ?, ?, ?)
				 ON CONFLICT (entity_uid, layer) DO UPDATE SET data = excluded.data, rev = rev + 1, updated_by = excluded.updated_by, updated_seq = excluded.updated_seq`,
				toUID, layer, ownerDeptID, rev+1, data, actorID, seq,
			); err != nil {
				return fmt.Errorf("copy layer %s: %w", layer, err)
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM twin_layers WHERE entity_uid = ? AND layer = ?`, fromUID, layer); err != nil {
				return err
			}
		}

		// Re-point relations whose src_uid was fromUID to toUID.
		if _, err := tx.ExecContext(ctx, `UPDATE twin_relations SET src_uid = ? WHERE src_uid = ?`, toUID, fromUID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE twin_relations SET dst_uid = ? WHERE dst_uid = ?`, toUID, fromUID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE twin_entities SET status = 'archived', updated_seq = ? WHERE uid = ?`, seq, fromUID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE twin_entities SET updated_seq = ? WHERE uid = ?`, seq, toUID); err != nil {
			return err
		}

		patchBytes, _ := json.Marshal(map[string]any{"from_uid": fromUID, "to_uid": toUID, "layers": layers})
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO twin_patches_ts (ts, seq, project_id, entity_uid, layer, op, actor_id, patch_json)
			 VALUES (?, ?, ?, ?, 'elec', 'rebind', ?, ?)`,
			ts, seq, projectID, toUID, actorID, string(patchBytes),
		); err != nil {
			return err
		}
		ev = TwinPatchEvent{
			TS:        ts,
			Seq:       seq,
			ProjectID: projectID,
			EntityUID: toUID,
			Layer:     "elec",
			Op:        "rebind",
			ActorID:   actorID,
			PatchJSON: patchBytes,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ev, nil
}

// GetComposedEntity returns a single shared entity composed with all department layers and relations.
func (s *Store) GetComposedEntity(ctx context.Context, uid string) (*TwinEntity, error) {
	var e TwinEntity
	err := s.db.QueryRowContext(ctx,
		`SELECT uid, project_id, kind, display_name, status, created_seq, updated_seq
		   FROM twin_entities WHERE uid = ?`, uid,
	).Scan(&e.UID, &e.ProjectID, &e.Kind, &e.DisplayName, &e.Status, &e.CreatedSeq, &e.UpdatedSeq)
	if err != nil {
		return nil, ErrNotFound
	}
	e.Layers = make(map[string]TwinLayerSnapshot)

	lrows, err := s.db.QueryContext(ctx,
		`SELECT layer, owner_dept_id, rev, data, updated_by, updated_seq
		   FROM twin_layers WHERE entity_uid = ? ORDER BY layer`, uid)
	if err != nil {
		return nil, err
	}
	defer lrows.Close()
	for lrows.Next() {
		var l TwinLayerSnapshot
		var raw string
		if err := lrows.Scan(&l.Layer, &l.OwnerDeptID, &l.Rev, &raw, &l.UpdatedBy, &l.UpdatedSeq); err != nil {
			return nil, err
		}
		l.Data = json.RawMessage(raw)
		e.Layers[l.Layer] = l
	}
	if err := lrows.Err(); err != nil {
		return nil, err
	}

	rrows, err := s.db.QueryContext(ctx,
		`SELECT src_uid, rel_type, dst_uid, layer, meta
		   FROM twin_relations WHERE src_uid = ? OR dst_uid = ? ORDER BY src_uid, rel_type, dst_uid`, uid, uid)
	if err != nil {
		return nil, err
	}
	defer rrows.Close()
	for rrows.Next() {
		var r TwinRelation
		var raw string
		if err := rrows.Scan(&r.SrcUID, &r.RelType, &r.DstUID, &r.Layer, &raw); err != nil {
			return nil, err
		}
		r.Meta = json.RawMessage(raw)
		e.Relations = append(e.Relations, r)
	}
	return &e, rrows.Err()
}

// ListComposedEntities returns all entities in a project composed with their department overlay layers.
func (s *Store) ListComposedEntities(ctx context.Context, projectID int64, includeArchived bool) ([]TwinEntity, error) {
	q := `SELECT uid, project_id, kind, display_name, status, created_seq, updated_seq
	        FROM twin_entities WHERE project_id = ?`
	if !includeArchived {
		q += ` AND status <> 'archived'`
	}
	q += ` ORDER BY created_seq, uid`

	rows, err := s.db.QueryContext(ctx, q, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var list []TwinEntity
	idx := make(map[string]int)
	for rows.Next() {
		var e TwinEntity
		if err := rows.Scan(&e.UID, &e.ProjectID, &e.Kind, &e.DisplayName, &e.Status, &e.CreatedSeq, &e.UpdatedSeq); err != nil {
			return nil, err
		}
		e.Layers = make(map[string]TwinLayerSnapshot)
		idx[e.UID] = len(list)
		list = append(list, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(list) == 0 {
		return list, nil
	}

	lrows, err := s.db.QueryContext(ctx, `
		SELECT l.entity_uid, l.layer, l.owner_dept_id, l.rev, l.data, l.updated_by, l.updated_seq
		  FROM twin_layers l
		  JOIN twin_entities e ON e.uid = l.entity_uid
		 WHERE e.project_id = ?`, projectID)
	if err != nil {
		return nil, err
	}
	defer lrows.Close()
	for lrows.Next() {
		var uid, raw string
		var l TwinLayerSnapshot
		if err := lrows.Scan(&uid, &l.Layer, &l.OwnerDeptID, &l.Rev, &raw, &l.UpdatedBy, &l.UpdatedSeq); err != nil {
			return nil, err
		}
		if pos, ok := idx[uid]; ok {
			l.Data = json.RawMessage(raw)
			list[pos].Layers[l.Layer] = l
		}
	}
	if err := lrows.Err(); err != nil {
		return nil, err
	}

	rrows, err := s.db.QueryContext(ctx, `
		SELECT r.src_uid, r.rel_type, r.dst_uid, r.layer, r.meta
		  FROM twin_relations r
		  JOIN twin_entities e ON e.uid = r.src_uid
		 WHERE e.project_id = ?`, projectID)
	if err != nil {
		return nil, err
	}
	defer rrows.Close()
	for rrows.Next() {
		var r TwinRelation
		var raw string
		if err := rrows.Scan(&r.SrcUID, &r.RelType, &r.DstUID, &r.Layer, &raw); err != nil {
			return nil, err
		}
		r.Meta = json.RawMessage(raw)
		if pos, ok := idx[r.SrcUID]; ok {
			list[pos].Relations = append(list[pos].Relations, r)
		}
	}
	return list, rrows.Err()
}

// QueryUnwiredDevices finds active mechanical actuators/sensors that do not yet have an electrical layer.
func (s *Store) QueryUnwiredDevices(ctx context.Context, projectID int64) ([]UnwiredDevice, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.uid, e.kind, e.display_name, m.data, e.updated_seq
		  FROM twin_entities e
		  JOIN twin_layers m  ON m.entity_uid = e.uid AND m.layer = 'mech'
		  LEFT JOIN twin_layers el ON el.entity_uid = e.uid AND el.layer = 'elec'
		 WHERE e.project_id = ?
		   AND e.status = 'active'
		   AND e.kind IN ('cylinder', 'sensor', 'motor', 'robot', 'valve', 'conveyor')
		   AND el.entity_uid IS NULL
		 ORDER BY e.updated_seq`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UnwiredDevice
	for rows.Next() {
		var d UnwiredDevice
		var raw string
		if err := rows.Scan(&d.UID, &d.Kind, &d.DisplayName, &raw, &d.UpdatedSeq); err != nil {
			return nil, err
		}
		d.MechData = json.RawMessage(raw)
		out = append(out, d)
	}
	return out, rows.Err()
}

// QueryUnboundControlDevices finds devices that have been wired (elec) but lack control/PLC logic (ctrl).
func (s *Store) QueryUnboundControlDevices(ctx context.Context, projectID int64) ([]UnwiredDevice, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT e.uid, e.kind, e.display_name, el.data, e.updated_seq
		  FROM twin_entities e
		  JOIN twin_layers el ON el.entity_uid = e.uid AND el.layer = 'elec'
		  LEFT JOIN twin_layers ct ON ct.entity_uid = e.uid AND ct.layer = 'ctrl'
		 WHERE e.project_id = ?
		   AND e.status = 'active'
		   AND ct.entity_uid IS NULL
		 ORDER BY e.updated_seq`, projectID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UnwiredDevice
	for rows.Next() {
		var d UnwiredDevice
		var raw string
		if err := rows.Scan(&d.UID, &d.Kind, &d.DisplayName, &raw, &d.UpdatedSeq); err != nil {
			return nil, err
		}
		d.MechData = json.RawMessage(raw)
		out = append(out, d)
	}
	return out, rows.Err()
}

// QueryImpactGraph uses BangDB's native graph_walk over twin_relations to trace
// all connected equipment/components across mechanical, electrical, and control boundaries.
func (s *Store) QueryImpactGraph(ctx context.Context, startUID string, maxDepth int, direction string) ([]GraphHit, error) {
	if direction == "" {
		direction = "both"
	}
	if maxDepth <= 0 {
		maxDepth = 5
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT w.node, w.depth, e.kind, e.display_name, e.status
		  FROM graph_walk('twin_relations', 'src_uid', 'dst_uid', ?, ?, ?) w
		  JOIN twin_entities e ON e.uid = w.node
		 ORDER BY w.depth, w.node`, startUID, maxDepth, direction)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []GraphHit
	for rows.Next() {
		var h GraphHit
		if err := rows.Scan(&h.UID, &h.Depth, &h.Kind, &h.DisplayName, &h.Status); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, rows.Err()
}

// DeltaSince returns all patch events after lastSeq so reconnecting apps catch up with zero file copies.
func (s *Store) DeltaSince(ctx context.Context, projectID, lastSeq int64) ([]TwinPatchEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT ts, seq, project_id, entity_uid, layer, op, actor_id, patch_json
		  FROM twin_patches_ts
		 WHERE project_id = ? AND seq > ?
		 ORDER BY seq ASC`, projectID, lastSeq)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TwinPatchEvent
	for rows.Next() {
		var ev TwinPatchEvent
		var raw string
		if err := rows.Scan(&ev.TS, &ev.Seq, &ev.ProjectID, &ev.EntityUID, &ev.Layer, &ev.Op, &ev.ActorID, &raw); err != nil {
			return nil, err
		}
		ev.PatchJSON = json.RawMessage(raw)
		out = append(out, ev)
	}
	return out, rows.Err()
}

// CreateCheckpoint tags the project's current seq for reproducible FAT/documentation without copying files.
func (s *Store) CreateCheckpoint(ctx context.Context, projectID int64, name, note string, actorID int64) (*Checkpoint, error) {
	var cp Checkpoint
	ts := nowMillis()
	err := s.db.Update(func(tx *bangdb.Tx) error {
		var seq int64
		if err := tx.QueryRow(`SELECT latest_seq FROM projects WHERE id = ?`, projectID).Scan(&seq); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx,
			`INSERT INTO twin_checkpoints (project_id, name, seq, note, created_by, created_at)
			 VALUES (?, ?, ?, ?, ?, ?)`,
			projectID, name, seq, note, actorID, ts,
		)
		if err != nil {
			return err
		}
		cp = Checkpoint{
			ID:        res.LastInsertID,
			ProjectID: projectID,
			Name:      name,
			Seq:       seq,
			Note:      note,
			CreatedBy: actorID,
			CreatedAt: ts,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &cp, nil
}
