// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package atepg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

// An Actor is stored in two rows. The actors row holds the fields clients
// write. The actor_statuses row holds the Actor's metadata and status.
//
// Every write updates the actor_statuses row, guarded on its uid and version,
// so that row's version is the Actor's version and one row orders all writes.
// A write that leaves the client-written fields as they were does not touch
// the actors row.

const (
	getActorSQL = `
		SELECT a.proto, s.proto
		FROM actors a
		JOIN actor_statuses s ON s.atespace = a.atespace AND s.actor_name = a.name
		WHERE a.atespace = $1 AND a.name = $2`

	getActorForUpdateSQL = `
		SELECT s.uid, s.version, a.proto, s.proto
		FROM actors a
		JOIN actor_statuses s ON s.atespace = a.atespace AND s.actor_name = a.name
		WHERE a.atespace = $1 AND a.name = $2`

	listActorsScopedSQL = `
		SELECT a.name, a.proto, s.proto
		FROM actors a
		JOIN actor_statuses s ON s.atespace = a.atespace AND s.actor_name = a.name
		WHERE a.atespace = $1 AND ($2::text IS NULL OR a.name > $2)
		ORDER BY a.name
		LIMIT $3`

	listActorsGlobalSQL = `
		SELECT a.atespace, a.name, a.proto, s.proto
		FROM actors a
		JOIN actor_statuses s ON s.atespace = a.atespace AND s.actor_name = a.name
		WHERE $1::text IS NULL OR (a.atespace, a.name) > ($1, $2)
		ORDER BY a.atespace, a.name
		LIMIT $3`

	// Both rows go in with one statement, so they commit together without a
	// transaction of their own.
	createActorSQL = `
		WITH actor AS (
			INSERT INTO actors (atespace, name, uid, version, proto)
			VALUES ($1, $2, $3, $4, $5)
		)
		INSERT INTO actor_statuses (atespace, actor_name, uid, version, proto)
		VALUES ($1, $2, $3, $4, $6)`

	updateActorStatusSQL = `
		UPDATE actor_statuses SET version = $1, proto = $2
		WHERE atespace = $3 AND actor_name = $4 AND uid = $5 AND version = $6`

	// The actors row is written only if the guarded actor_statuses update
	// matched.
	updateActorSQL = `
		WITH status AS (
			UPDATE actor_statuses SET version = $1, proto = $2
			WHERE atespace = $3 AND actor_name = $4 AND uid = $5 AND version = $6
			RETURNING 1
		)
		UPDATE actors SET version = $1, proto = $7
		WHERE atespace = $3 AND name = $4 AND EXISTS (SELECT 1 FROM status)`
)

// marshalActor encodes actor as its two rows: spec is the fields clients
// write, and status is its metadata and status.
func marshalActor(actor *ateapi.Actor) (spec, status []byte, err error) {
	status, err = proto.Marshal(&ateapi.Actor{Metadata: actor.Metadata, Status: actor.Status})
	if err != nil {
		return nil, nil, err
	}
	metadata, actorStatus := actor.Metadata, actor.Status
	actor.Metadata, actor.Status = nil, nil
	// Deterministic, so an update can tell from the bytes whether the spec
	// changed.
	spec, err = proto.MarshalOptions{Deterministic: true}.Marshal(actor)
	actor.Metadata, actor.Status = metadata, actorStatus
	if err != nil {
		return nil, nil, err
	}
	return spec, status, nil
}

// storedActorBytes joins an Actor's two rows into one encoding of the whole
// Actor. Decoding concatenated encodings merges them, and the two rows set
// no field in common.
func storedActorBytes(spec, status []byte) []byte {
	return slices.Concat(spec, status)
}

func (p *Persistence) CreateActor(ctx context.Context, actor *ateapi.Actor) (*ateapi.Actor, error) {
	atespace := actor.GetMetadata().GetAtespace()
	name := actor.GetMetadata().GetName()

	// TODO: doing a full clone here is wasteful - the caller already has to
	// make modifications to the actor before passing it in, so we can safely
	// mutate it in place.  This breaks some of the contract tests, so we can
	// fix it later.
	dbActor := proto.Clone(actor).(*ateapi.Actor)
	setCreateMetadata(dbActor.Metadata)
	if err := validateSnapshotURIs("actor "+resources.ActorRefFromActor(dbActor).String(), dbActor.GetStatus().GetSnapshots()...); err != nil {
		return nil, err
	}

	spec, status, err := marshalActor(dbActor)
	if err != nil {
		return nil, fmt.Errorf("marshaling actor: %w", err)
	}

	_, err = p.pool.Exec(ctx, createActorSQL,
		atespace, name, dbActor.GetMetadata().GetUid(), dbActor.GetMetadata().GetVersion(), spec, status)
	if err != nil {
		if isUniqueViolation(err) {
			return nil, store.ErrAlreadyExists
		}
		if isForeignKeyViolation(err) {
			// The atespace referenced by this actor doesn't exist (or was
			// deleted concurrently with the control API's own pre-check).
			return nil, store.ErrFailedPrecondition
		}
		return nil, fmt.Errorf("inserting actor %s/%s: %w", atespace, name, err)
	}
	return dbActor, nil
}

func (p *Persistence) GetActor(ctx context.Context, actorRef resources.ActorRef) (*ateapi.Actor, error) {
	var spec, status []byte
	err := p.pool.QueryRow(ctx, getActorSQL, actorRef.Atespace, actorRef.Name).Scan(&spec, &status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting actor %s/%s: %w", actorRef.Atespace, actorRef.Name, err)
	}
	out := &ateapi.Actor{}
	if err := unmarshalStored(storedActorBytes(spec, status), out); err != nil {
		return nil, fmt.Errorf("unmarshaling actor: %w", err)
	}
	return out, nil
}

func (p *Persistence) UpdateActor(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	if err := precondition.ValidateRequired(); err != nil {
		return nil, err
	}
	return updateActor(ctx, p.pool, actorRef, precondition, mutate, false)
}

func (p *Persistence) MarkActorForDeletion(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.Actor) error) (*ateapi.Actor, error) {
	return updateActor(ctx, p.pool, actorRef, precondition, mutate, true)
}

// updateActor applies mutate to the stored actor through q, which is the pool
// or a transaction the write must commit with.
func updateActor(ctx context.Context, q querier, actorRef resources.ActorRef, precondition store.Precondition, mutate func(*ateapi.Actor) error, markForDeletion bool) (*ateapi.Actor, error) {
	atespace, name := actorRef.Atespace, actorRef.Name
	var currentUID string
	var currentVersion int64
	var currentSpec, currentStatus []byte
	if err := q.QueryRow(ctx, getActorForUpdateSQL, atespace, name).Scan(&currentUID, &currentVersion, &currentSpec, &currentStatus); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting actor %s/%s for update: %w", atespace, name, err)
	}

	dbActor := &ateapi.Actor{}
	if err := unmarshalStored(storedActorBytes(currentSpec, currentStatus), dbActor); err != nil {
		return nil, fmt.Errorf("unmarshaling actor for update: %w", err)
	}
	if err := validateProtoMetadataMatchesColumns("actor "+actorRef.String(), dbActor.GetMetadata(), currentUID, currentVersion); err != nil {
		return nil, err
	}
	if err := precondition.Check(dbActor.GetMetadata()); err != nil {
		return nil, err
	}
	oldMeta := proto.CloneOf(dbActor.Metadata)
	if mutate != nil {
		if err := mutate(dbActor); err != nil {
			return nil, err
		}
	}
	if err := validateSnapshotURIs("actor "+actorRef.String(), dbActor.GetStatus().GetSnapshots()...); err != nil {
		return nil, err
	}
	// Stored metadata is authoritative; discard any metadata edits made by the
	// closure and derive the next revision from the state this attempt read.
	dbActor.Metadata = setUpdateMetadata(oldMeta)
	if markForDeletion && dbActor.Metadata.DeleteTime == nil {
		dbActor.Metadata.DeleteTime = proto.CloneOf(dbActor.Metadata.UpdateTime)
	}

	spec, status, err := marshalActor(dbActor)
	if err != nil {
		return nil, fmt.Errorf("marshaling actor: %w", err)
	}
	query := updateActorStatusSQL
	args := []any{dbActor.GetMetadata().GetVersion(), status, atespace, name, currentUID, currentVersion}
	if !bytes.Equal(spec, currentSpec) {
		query = updateActorSQL
		args = append(args, spec)
	}
	commandTag, err := q.Exec(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("updating actor %s/%s: %w", atespace, name, err)
	}
	if commandTag.RowsAffected() == 0 {
		return nil, store.ErrVersionConflict
	}
	if commandTag.RowsAffected() != 1 {
		return nil, fmt.Errorf("updating actor %s/%s affected %d rows, want 1", atespace, name, commandTag.RowsAffected())
	}
	return dbActor, nil
}

func (p *Persistence) DeleteActor(ctx context.Context, actorRef resources.ActorRef, precondition store.Precondition) (*ateapi.Actor, error) {
	atespace, name := actorRef.Atespace, actorRef.Name
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning actor delete: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	// Both rows are locked so the Actor checked is the one the DELETE removes.
	var spec, status []byte
	err = tx.QueryRow(ctx, getActorSQL+` FOR UPDATE`, atespace, name).Scan(&spec, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("locking actor %s/%s: %w", atespace, name, err)
	}
	deleted := &ateapi.Actor{}
	if err := unmarshalStored(storedActorBytes(spec, status), deleted); err != nil {
		return nil, fmt.Errorf("unmarshaling actor to delete: %w", err)
	}
	if err := precondition.Check(deleted.GetMetadata()); err != nil {
		return nil, err
	}
	if deleted.GetStatus().GetWorkerAssignment() != nil {
		return nil, fmt.Errorf("%w: actor %s/%s is still assigned to a worker", store.ErrFailedPrecondition, atespace, name)
	}
	// The actor_statuses row goes with it, by ON DELETE CASCADE.
	if _, err := tx.Exec(ctx, `DELETE FROM actors WHERE atespace = $1 AND name = $2`, atespace, name); err != nil {
		return nil, fmt.Errorf("deleting actor %s/%s: %w", atespace, name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing actor delete %s/%s: %w", atespace, name, err)
	}
	return deleted, nil
}

func (p *Persistence) ListActors(ctx context.Context, atespace string, opts store.ListOptions) (store.ListResponse[*ateapi.Actor], error) {
	opts, err := store.NormalizeListOptions(opts)
	if err != nil {
		return store.ListResponse[*ateapi.Actor]{}, err
	}
	var items []*ateapi.Actor
	var nextToken string
	if atespace != "" {
		items, nextToken, err = p.listActorsScoped(ctx, atespace, opts.PageSize, opts.PageToken)
	} else {
		items, nextToken, err = p.listActorsGlobal(ctx, opts.PageSize, opts.PageToken)
	}
	if err != nil {
		return store.ListResponse[*ateapi.Actor]{}, err
	}
	return store.ListResponse[*ateapi.Actor]{Items: items, NextPageToken: nextToken}, nil
}

func (p *Persistence) listActorsScoped(ctx context.Context, atespace string, pageSize int32, pageTokenStr string) ([]*ateapi.Actor, string, error) {
	token, err := decodePageToken(pageTokenStr, kindActor, atespace, 1)
	if err != nil {
		return nil, "", err
	}
	var last *string
	if len(token.Last) > 0 {
		last = &token.Last[0]
	}

	rows, err := p.pool.Query(ctx, listActorsScopedSQL, atespace, last, int64(pageSize)+1)
	if err != nil {
		return nil, "", fmt.Errorf("listing actors in %q: %w", atespace, err)
	}
	defer rows.Close()

	var names []string
	var result []*ateapi.Actor
	for rows.Next() {
		var name string
		var spec, status []byte
		if err := rows.Scan(&name, &spec, &status); err != nil {
			return nil, "", fmt.Errorf("scanning actor row: %w", err)
		}
		a := &ateapi.Actor{}
		if err := unmarshalRow(storedActorBytes(spec, status), a, "actor", atespace, name); err != nil {
			return nil, "", err
		}
		result = append(result, a)
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("listing actors in %q: %w", atespace, err)
	}

	var nextToken string
	if len(result) > int(pageSize) {
		result = result[:pageSize]
		nextToken = encodePageToken(kindActor, atespace, []string{names[pageSize-1]})
	}
	return result, nextToken, nil
}

func (p *Persistence) listActorsGlobal(ctx context.Context, pageSize int32, pageTokenStr string) ([]*ateapi.Actor, string, error) {
	token, err := decodePageToken(pageTokenStr, kindActor, "", 2)
	if err != nil {
		return nil, "", err
	}
	var lastAtespace, lastName *string
	if len(token.Last) == 2 {
		lastAtespace, lastName = &token.Last[0], &token.Last[1]
	}

	rows, err := p.pool.Query(ctx, listActorsGlobalSQL, lastAtespace, lastName, int64(pageSize)+1)
	if err != nil {
		return nil, "", fmt.Errorf("listing actors: %w", err)
	}
	defer rows.Close()

	type key struct{ atespace, name string }
	var keys []key
	var result []*ateapi.Actor
	for rows.Next() {
		var k key
		var spec, status []byte
		if err := rows.Scan(&k.atespace, &k.name, &spec, &status); err != nil {
			return nil, "", fmt.Errorf("scanning actor row: %w", err)
		}
		a := &ateapi.Actor{}
		if err := unmarshalRow(storedActorBytes(spec, status), a, "actor", k.atespace, k.name); err != nil {
			return nil, "", err
		}
		result = append(result, a)
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("listing actors: %w", err)
	}

	var nextToken string
	if len(result) > int(pageSize) {
		result = result[:pageSize]
		last := keys[pageSize-1]
		nextToken = encodePageToken(kindActor, "", []string{last.atespace, last.name})
	}
	return result, nextToken, nil
}
