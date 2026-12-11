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

// Package benchseed loads suspended Actors straight into PostgreSQL with
// COPY, so a control plane benchmark can run against more Actors than
// PostgreSQL holds in memory without creating each through the API.
//
// It writes the rows ate-api-server itself would have stored. An Actor that
// differs from what the store writes back, such as one without its defaults,
// has its row rewritten on its first status change, which a benchmark would
// then measure.
package benchseed

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/defaults"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Mode is where a seeded Actor's spec comes from.
type Mode string

const (
	// SharedTemplate seeds one ActorTemplate that every Actor references.
	SharedTemplate Mode = "shared_template"
	// PerActorTemplate seeds ActorTemplates of their own for the Actors.
	PerActorTemplate Mode = "per_actor_template"
	// SelfContained seeds Actors that carry their spec.
	SelfContained Mode = "self_contained"
)

// Options says what to seed.
type Options struct {
	Atespace string
	Mode     Mode
	// Actors is how many Actors to seed, named Prefix followed by a
	// nine-digit index.
	Actors int
	// Templates is how many ActorTemplates PerActorTemplate seeds. Zero
	// means one per Actor. Fewer makes Actor i use template i % Templates.
	Templates int
	// SpecBytes is the encoded size each spec is padded to. Every spec gets
	// different padding that PostgreSQL cannot compress.
	SpecBytes int
	Prefix    string
	// WorkerSelector selects the workers of the benchmark's WorkerPool.
	WorkerSelector map[string]string
	// BatchSize is the rows per COPY. Zero means 10000.
	BatchSize int
	Logf      func(format string, args ...any)
}

// Result reports what Seed wrote and what it then found in the tables.
type Result struct {
	// SplitStatus says the schema keeps Actor status in actor_statuses.
	SplitStatus bool            `json:"split_status"`
	Actors      int             `json:"actors"`
	Templates   int             `json:"templates"`
	Elapsed     string          `json:"elapsed"`
	Tables      map[string]Size `json:"tables"`
	// SpecTable is the table whose proto column holds the per-Actor specs,
	// empty for SharedTemplate.
	SpecTable string `json:"spec_table,omitempty"`
	// DistinctSpecs is how many different values SpecTable's proto column
	// holds among the seeded rows.
	DistinctSpecs int64 `json:"distinct_specs,omitempty"`
	// StoredToRawRatio is the stored size of that column over its raw size
	// in a sample of rows. Below 1, PostgreSQL compressed the specs.
	StoredToRawRatio float64 `json:"stored_to_raw_ratio,omitempty"`
}

// Size is the disk space of one table.
type Size struct {
	HeapBytes  int64 `json:"heap_bytes"`
	ToastBytes int64 `json:"toast_bytes"`
	IndexBytes int64 `json:"index_bytes"`
	Rows       int64 `json:"rows"`
}

// Seed loads the Actors o describes, and their ActorTemplates, through conn.
// It finds out from the schema whether Actor status has its own table.
func Seed(ctx context.Context, conn *pgx.Conn, o Options) (*Result, error) {
	if err := o.validate(); err != nil {
		return nil, err
	}
	if o.BatchSize == 0 {
		o.BatchSize = 10000
	}
	if o.Logf == nil {
		o.Logf = func(string, ...any) {}
	}
	templates := 0
	switch o.Mode {
	case SharedTemplate:
		templates = 1
	case PerActorTemplate:
		templates = o.Templates
		if templates == 0 {
			templates = o.Actors
		}
	}
	start := time.Now()
	res := &Result{Actors: o.Actors, Templates: templates}
	if err := conn.QueryRow(ctx, `SELECT to_regclass('actor_statuses') IS NOT NULL`).Scan(&res.SplitStatus); err != nil {
		return nil, fmt.Errorf("looking for actor_statuses: %w", err)
	}
	o.Logf("seeding %d actors and %d templates, mode %s, split status %v", o.Actors, templates, o.Mode, res.SplitStatus)

	if err := ensureAtespace(ctx, conn, o.Atespace); err != nil {
		return nil, fmt.Errorf("ensuring atespace %q: %w", o.Atespace, err)
	}
	if err := seedTemplates(ctx, conn, o, templates); err != nil {
		return nil, err
	}
	if err := seedActors(ctx, conn, o, templates, res.SplitStatus); err != nil {
		return nil, err
	}

	tables := []string{"actors", "actor_templates"}
	if res.SplitStatus {
		tables = append(tables, "actor_statuses")
	}
	for _, table := range tables {
		// The run that follows should not start with autovacuum's first
		// pass over the seeded rows.
		if err := logPhase(ctx, o.Logf, "VACUUM ANALYZE "+table, func() error {
			_, err := conn.Exec(ctx, "VACUUM ANALYZE "+pgx.Identifier{table}.Sanitize())
			return err
		}); err != nil {
			return nil, fmt.Errorf("vacuuming %s: %w", table, err)
		}
	}
	if err := logPhase(ctx, o.Logf, "CHECKPOINT", func() error {
		_, err := conn.Exec(ctx, "CHECKPOINT")
		return err
	}); err != nil {
		return nil, fmt.Errorf("checkpointing: %w", err)
	}
	var err error
	if res.Tables, err = sizes(ctx, conn, tables); err != nil {
		return nil, err
	}
	if err := logPhase(ctx, o.Logf, "checking specs", func() error {
		return checkSpecs(ctx, conn, o, res)
	}); err != nil {
		return nil, err
	}
	res.Elapsed = time.Since(start).Round(time.Millisecond).String()
	return res, nil
}

func (o Options) validate() error {
	switch o.Mode {
	case SharedTemplate, PerActorTemplate, SelfContained:
	default:
		return fmt.Errorf("unknown mode %q", o.Mode)
	}
	switch {
	case o.Atespace == "":
		return errors.New("atespace is required")
	case o.Prefix == "":
		return errors.New("prefix is required")
	case o.Actors < 1:
		return fmt.Errorf("actors must be at least 1, got %d", o.Actors)
	case o.Templates < 0 || o.Templates > o.Actors:
		return fmt.Errorf("templates must be between 0 and actors, got %d", o.Templates)
	case o.Templates != 0 && o.Mode != PerActorTemplate:
		return fmt.Errorf("templates is for mode %s", PerActorTemplate)
	case o.SpecBytes < 0:
		return fmt.Errorf("spec bytes must not be negative, got %d", o.SpecBytes)
	}
	return nil
}

// ActorName is the name of seeded Actor i.
func ActorName(prefix string, i int) string {
	return fmt.Sprintf("%s%09d", prefix, i)
}

func templateName(o Options, i int) string {
	if o.Mode == SharedTemplate {
		return o.Prefix + "template"
	}
	return "tmpl-" + ActorName(o.Prefix, i)
}

// Spec returns the spec of index i padded to specBytes. Its padding is
// random hex, which PostgreSQL's compression cannot shrink, drawn from a
// generator seeded with i, so no two indexes share a spec.
func Spec(i, specBytes int) *ateapi.ActorSpec {
	r := rand.New(rand.NewPCG(uint64(i), uint64(specBytes)))
	randHex := func(n int) string {
		b := make([]byte, (n+1)/2)
		for j := 0; j < len(b); j += 8 {
			v := r.Uint64()
			for k := j; k < len(b) && k < j+8; k++ {
				b[k] = byte(v)
				v >>= 8
			}
		}
		return hex.EncodeToString(b)[:n]
	}
	spec := &ateapi.ActorSpec{
		Containers: []*ateapi.Container{{
			Name:    "main",
			Image:   "registry.example/benchmark/agent@sha256:" + randHex(64),
			Command: []string{"/usr/local/bin/agent"},
		}},
		Resources: &ateapi.ResourceRequirements{
			Limits: &ateapi.Resources{CpuMillicores: 10, MemoryBytes: 64 << 20},
		},
		// The ActorTemplate reconciler bakes no golden snapshot for it.
		SnapshotConfig: &ateapi.SnapshotConfig{
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			},
		},
	}
	// Container.env holds at most 32 entries.
	const maxEnv, maxValue = 32, 512
	c := spec.Containers[0]
	for n := 0; proto.Size(spec) < specBytes && len(c.Env) < maxEnv; n++ {
		// An entry costs about 20 bytes besides its value.
		value := min(max(specBytes-proto.Size(spec)-20, 16), maxValue)
		c.Env = append(c.Env, &ateapi.EnvVar{Name: fmt.Sprintf("BENCH_CFG_%02d", n), Value: randHex(value)})
	}
	return spec
}

func newMetadata(atespace, name string, now *timestamppb.Timestamp) *ateapi.ResourceMetadata {
	return &ateapi.ResourceMetadata{
		Atespace:   atespace,
		Name:       name,
		Uid:        uuid.NewString(),
		Version:    1,
		CreateTime: now,
		UpdateTime: now,
	}
}

func newTemplate(o Options, i int, now *timestamppb.Timestamp) *ateapi.ActorTemplate {
	spec := Spec(i, o.SpecBytes)
	t := &ateapi.ActorTemplate{
		Metadata:       newMetadata(o.Atespace, templateName(o, i), now),
		WorkerSelector: &ateapi.Selector{MatchLabels: o.WorkerSelector},
		Containers:     spec.Containers,
		Volumes:        spec.Volumes,
		SnapshotConfig: spec.SnapshotConfig,
		Resources:      spec.Resources,
	}
	defaults.Apply(t)
	return t
}

func newActor(o Options, i, templates int, now *timestamppb.Timestamp) *ateapi.Actor {
	a := &ateapi.Actor{
		Metadata: newMetadata(o.Atespace, ActorName(o.Prefix, i), now),
		Status:   &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
	}
	switch o.Mode {
	case SharedTemplate:
		a.ActorTemplate = &ateapi.ObjectRef{Atespace: o.Atespace, Name: templateName(o, 0)}
	case PerActorTemplate:
		a.ActorTemplate = &ateapi.ObjectRef{Atespace: o.Atespace, Name: templateName(o, i%templates)}
	case SelfContained:
		a.WorkerSelector = &ateapi.Selector{MatchLabels: o.WorkerSelector}
		a.Spec = Spec(i, o.SpecBytes)
	}
	// The API layer applies the defaults before it stores an Actor.
	defaults.Apply(a)
	return a
}

// splitRows encodes actor as atepg stores it once Actor status has its own
// table: the fields clients write in actors.proto, encoded deterministically,
// and the metadata and status in actor_statuses.proto.
func splitRows(actor *ateapi.Actor) (spec, status []byte, err error) {
	status, err = proto.Marshal(&ateapi.Actor{Metadata: actor.Metadata, Status: actor.Status})
	if err != nil {
		return nil, nil, err
	}
	meta, st := actor.Metadata, actor.Status
	actor.Metadata, actor.Status = nil, nil
	spec, err = proto.MarshalOptions{Deterministic: true}.Marshal(actor)
	actor.Metadata, actor.Status = meta, st
	if err != nil {
		return nil, nil, err
	}
	return spec, status, nil
}

func ensureAtespace(ctx context.Context, conn *pgx.Conn, name string) error {
	now := timestamppb.Now()
	atespace := &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{
		Name: name, Uid: uuid.NewString(), Version: 1, CreateTime: now, UpdateTime: now,
	}}
	defaults.Apply(atespace)
	b, err := proto.Marshal(atespace)
	if err != nil {
		return err
	}
	_, err = conn.Exec(ctx, `
		INSERT INTO atespaces (name, uid, version, proto)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO NOTHING`,
		name, atespace.Metadata.Uid, atespace.Metadata.Version, b)
	return err
}

var rowColumns = []string{"atespace", "name", "uid", "version", "proto"}

func seedTemplates(ctx context.Context, conn *pgx.Conn, o Options, templates int) error {
	now := timestamppb.Now()
	for from := 0; from < templates; from += o.BatchSize {
		to := min(from+o.BatchSize, templates)
		rows := make([][]any, 0, to-from)
		for i := from; i < to; i++ {
			t := newTemplate(o, i, now)
			b, err := proto.Marshal(t)
			if err != nil {
				return fmt.Errorf("encoding template %d: %w", i, err)
			}
			rows = append(rows, []any{o.Atespace, t.Metadata.Name, t.Metadata.Uid, t.Metadata.Version, b})
		}
		if _, err := conn.CopyFrom(ctx, pgx.Identifier{"actor_templates"}, rowColumns, pgx.CopyFromRows(rows)); err != nil {
			return fmt.Errorf("copying templates %d to %d: %w", from, to, err)
		}
		if to%(20*o.BatchSize) == 0 || to == templates {
			o.Logf("seeded %d of %d templates", to, templates)
		}
	}
	return nil
}

func seedActors(ctx context.Context, conn *pgx.Conn, o Options, templates int, splitStatus bool) error {
	now := timestamppb.Now()
	statusColumns := []string{"atespace", "actor_name", "uid", "version", "proto"}
	for from := 0; from < o.Actors; from += o.BatchSize {
		to := min(from+o.BatchSize, o.Actors)
		actorRows := make([][]any, 0, to-from)
		var statusRows [][]any
		for i := from; i < to; i++ {
			a := newActor(o, i, templates, now)
			m := a.Metadata
			if !splitStatus {
				b, err := proto.Marshal(a)
				if err != nil {
					return fmt.Errorf("encoding actor %d: %w", i, err)
				}
				actorRows = append(actorRows, []any{o.Atespace, m.Name, m.Uid, m.Version, b})
				continue
			}
			spec, status, err := splitRows(a)
			if err != nil {
				return fmt.Errorf("encoding actor %d: %w", i, err)
			}
			actorRows = append(actorRows, []any{o.Atespace, m.Name, m.Uid, m.Version, spec})
			statusRows = append(statusRows, []any{o.Atespace, m.Name, m.Uid, m.Version, status})
		}
		// One transaction per batch, so no Actor is left with one row of two.
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"actors"}, rowColumns, pgx.CopyFromRows(actorRows)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("copying actors %d to %d: %w", from, to, err)
		}
		if splitStatus {
			if _, err := tx.CopyFrom(ctx, pgx.Identifier{"actor_statuses"}, statusColumns, pgx.CopyFromRows(statusRows)); err != nil {
				_ = tx.Rollback(ctx)
				return fmt.Errorf("copying actor statuses %d to %d: %w", from, to, err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("committing actors %d to %d: %w", from, to, err)
		}
		if to%(20*o.BatchSize) == 0 || to == o.Actors {
			o.Logf("seeded %d of %d actors", to, o.Actors)
		}
	}
	return nil
}

func sizes(ctx context.Context, conn *pgx.Conn, tables []string) (map[string]Size, error) {
	out := map[string]Size{}
	for _, table := range tables {
		var s Size
		err := conn.QueryRow(ctx, `
			SELECT pg_relation_size(c.oid),
			       CASE WHEN c.reltoastrelid = 0 THEN 0 ELSE pg_total_relation_size(c.reltoastrelid) END,
			       pg_indexes_size(c.oid),
			       c.reltuples::bigint
			FROM pg_class c
			WHERE c.oid = to_regclass($1)`, table).Scan(&s.HeapBytes, &s.ToastBytes, &s.IndexBytes, &s.Rows)
		if err != nil {
			return nil, fmt.Errorf("reading the size of %s: %w", table, err)
		}
		out[table] = s
	}
	return out, nil
}

// checkSpecs counts the different specs among the seeded rows and compares
// their stored size with their raw size, and fails if two rows share a spec
// or PostgreSQL compressed them.
func checkSpecs(ctx context.Context, conn *pgx.Conn, o Options, res *Result) error {
	var like string
	switch o.Mode {
	case SharedTemplate:
		return nil
	case PerActorTemplate:
		res.SpecTable, like = "actor_templates", "tmpl-"+o.Prefix+"%"
	case SelfContained:
		res.SpecTable, like = "actors", o.Prefix+"%"
	}
	table := pgx.Identifier{res.SpecTable}.Sanitize()
	var rows int64
	// Group on md5(proto) in a subquery so PostgreSQL hashes the 32-byte
	// digest instead of spilling the full proto column to disk.
	err := conn.QueryRow(ctx, `
		SELECT coalesce(sum(c), 0)::bigint, count(*)
		FROM (SELECT count(*) AS c FROM `+table+` WHERE atespace = $1 AND name LIKE $2 GROUP BY md5(proto)) hashes`,
		o.Atespace, like).Scan(&rows, &res.DistinctSpecs)
	if err != nil {
		return fmt.Errorf("counting distinct specs: %w", err)
	}
	if res.DistinctSpecs != rows {
		return fmt.Errorf("%s holds %d rows but %d distinct specs", res.SpecTable, rows, res.DistinctSpecs)
	}
	if o.SpecBytes == 0 {
		return nil
	}
	err = conn.QueryRow(ctx, `
		SELECT sum(pg_column_size(proto))::float8 / sum(octet_length(proto))
		FROM (SELECT proto FROM `+table+` WHERE atespace = $1 AND name LIKE $2 LIMIT 10000) sample`,
		o.Atespace, like).Scan(&res.StoredToRawRatio)
	if err != nil {
		return fmt.Errorf("comparing stored and raw spec sizes: %w", err)
	}
	if res.StoredToRawRatio < 0.95 {
		return fmt.Errorf("PostgreSQL stores the specs in %.0f%% of their size; the padding compresses", res.StoredToRawRatio*100)
	}
	return nil
}

// logPhase runs fn while logging its start, completion, and periodic
// heartbeats so long SQL statements do not leave kubectl exec idle.
func logPhase(ctx context.Context, logf func(string, ...any), label string, fn func() error) error {
	start := time.Now()
	logf("starting %s", label)
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				logf("still %s (%s elapsed)", label, time.Since(start).Round(time.Second))
			}
		}
	}()
	err := fn()
	close(done)
	<-stopped
	if err == nil {
		logf("finished %s (%s)", label, time.Since(start).Round(time.Millisecond))
	}
	return err
}

// String is r as one line of JSON, for a log.
func (r *Result) String() string {
	b, _ := json.Marshal(r)
	return string(b)
}
