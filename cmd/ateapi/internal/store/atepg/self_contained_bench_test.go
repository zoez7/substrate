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
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type benchLayout string

const (
	layoutSharedTemplate   benchLayout = "B1_SharedTmpl"
	layoutPerActorTemplate benchLayout = "B2_PerActorTmpl"
	layoutInlineProto      benchLayout = "V1_InlineProto"
	layoutSeparateColumn   benchLayout = "V2_SepColumn"
	layoutSepColToast      benchLayout = "V2_SepColToast"
	layoutSeparateTable    benchLayout = "V3_SepTable"
)

type opStats struct {
	count int
	total time.Duration
	p50   time.Duration
	p95   time.Duration
	p99   time.Duration
	qps   float64
}

type layoutResult struct {
	layout      benchLayout
	specLabel   string
	specBytes   int
	pgColBytes  int
	create      opStats
	createWAL   int64
	update      opStats
	updateWAL   int64
	hotRatio    float64
	tableBytes  int64
	toastBytes  int64
	indexBytes  int64
	totalBytes  int64
	getRoutePrj opStats
	getRouteFul opStats
	getResume   opStats
	listPrj     opStats
	listFul     opStats
}

func TestSelfContainedActorPostgresBench(t *testing.T) {
	if os.Getenv("RUN_SELF_CONTAINED_BENCH") != "1" {
		t.Skip("set RUN_SELF_CONTAINED_BENCH=1 to run")
	}
	basePool := requirePool(t)
	ctx := t.Context()

	const (
		numActors    = 5000
		numUpdates   = 10000
		numGetOps    = 5000
		numListOps   = 200
		concurrency  = 16
		listPageSize = 100
	)

	specSizes := []struct {
		label       string
		targetBytes int
	}{
		{"512B", 512},
		{"1.5KB", 1536},
		{"4KB", 4096},
	}

	layouts := []benchLayout{
		layoutSharedTemplate,
		layoutSeparateColumn,
		layoutSepColToast,
		layoutSeparateTable,
	}

	var results []layoutResult
	for _, sz := range specSizes {
		for _, layout := range layouts {
			res := runLayoutBench(t, ctx, basePool, layout, sz.label, sz.targetBytes, numActors, numUpdates, numGetOps, numListOps, concurrency, listPageSize)
			results = append(results, res)
		}
	}

	printBenchSummary(t, results, numActors, numUpdates, numGetOps, numListOps)
}

func runLayoutBench(
	t *testing.T,
	ctx context.Context,
	adminPool *pgxpool.Pool,
	layout benchLayout,
	specLabel string,
	targetSpecBytes int,
	numActors, numUpdates, numGetOps, numListOps, concurrency, listPageSize int,
) layoutResult {
	t.Helper()

	schema := fmt.Sprintf("bench_%s_%s", strings.ToLower(string(layout)), strings.ToLower(strings.ReplaceAll(specLabel, ".", "_")))
	if _, err := adminPool.Exec(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE"); err != nil {
		t.Fatalf("drop schema %s: %v", schema, err)
	}
	if _, err := adminPool.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}
	defer func() {
		_, _ = adminPool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	}()

	cfg, err := pgxpool.ParseConfig(containerDSN)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns = int32(concurrency * 2)
	cfg.MinConns = int32(concurrency)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("new pool: %v", err)
	}
	defer pool.Close()

	createBenchSchema(t, ctx, pool, layout)

	const atespace = "bench-ns"
	const sharedTmplName = "shared-template"

	// Build realistic templates/specs upfront so fixture generation doesn't pollute timings.
	sampleSpec := makeRealisticSpec(0, targetSpecBytes)
	sampleSpecBytes, err := proto.Marshal(sampleSpec)
	if err != nil {
		t.Fatalf("marshal sample spec: %v", err)
	}

	// Pre-generate per-actor specs (slightly unique per actor so each has distinct entropy/IDs).
	specs := make([]*ateapi.ActorTemplate, numActors)
	for i := range numActors {
		specs[i] = makeRealisticSpec(i, targetSpecBytes)
	}

	if layout == layoutSharedTemplate {
		tmpl := proto.CloneOf(sampleSpec)
		tmpl.Metadata = newMetadata(atespace, sharedTmplName)
		b, err := proto.Marshal(tmpl)
		if err != nil {
			t.Fatalf("marshal shared template: %v", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO actor_templates (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
			atespace, sharedTmplName, tmpl.Metadata.Uid, tmpl.Metadata.Version, b); err != nil {
			t.Fatalf("insert shared template: %v", err)
		}
	}

	actorNames := make([]string, numActors)
	for i := range numActors {
		actorNames[i] = fmt.Sprintf("actor-%06d", i)
	}

	// 1. CREATE
	walBeforeCreate := currentWAL(t, ctx, pool)
	createStats := runConcurrent(t, numActors, concurrency, func(i int) error {
		name := actorNames[i]
		actor := makeRealisticActor(atespace, name, sharedTmplName)
		switch layout {
		case layoutSharedTemplate:
			b, err := proto.Marshal(actor)
			if err != nil {
				return err
			}
			_, err = pool.Exec(ctx, `INSERT INTO actors (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
				atespace, name, actor.Metadata.Uid, actor.Metadata.Version, b)
			return err

		case layoutPerActorTemplate:
			tmplName := "tmpl-" + name
			actor.ActorTemplate.Name = tmplName
			tmpl := specs[i]
			tmpl.Metadata = newMetadata(atespace, tmplName)
			tb, err := proto.Marshal(tmpl)
			if err != nil {
				return err
			}
			if _, err := pool.Exec(ctx, `INSERT INTO actor_templates (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
				atespace, tmplName, tmpl.Metadata.Uid, tmpl.Metadata.Version, tb); err != nil {
				return err
			}
			ab, err := proto.Marshal(actor)
			if err != nil {
				return err
			}
			_, err = pool.Exec(ctx, `INSERT INTO actors (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
				atespace, name, actor.Metadata.Uid, actor.Metadata.Version, ab)
			return err

		case layoutInlineProto:
			actor.ActorTemplate = nil
			blob, err := marshalInline(actor, specs[i])
			if err != nil {
				return err
			}
			_, err = pool.Exec(ctx, `INSERT INTO actors (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
				atespace, name, actor.Metadata.Uid, actor.Metadata.Version, blob)
			return err

		case layoutSeparateColumn, layoutSepColToast:
			actor.ActorTemplate = nil
			ab, err := proto.Marshal(actor)
			if err != nil {
				return err
			}
			sb, err := proto.Marshal(specs[i])
			if err != nil {
				return err
			}
			_, err = pool.Exec(ctx, `INSERT INTO actors (atespace, name, uid, version, proto, spec) VALUES ($1, $2, $3, $4, $5, $6)`,
				atespace, name, actor.Metadata.Uid, actor.Metadata.Version, ab, sb)
			return err

		case layoutSeparateTable:
			actor.ActorTemplate = nil
			ab, err := proto.Marshal(actor)
			if err != nil {
				return err
			}
			sb, err := proto.Marshal(specs[i])
			if err != nil {
				return err
			}
			tx, err := pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx) //nolint:errcheck
			if _, err := tx.Exec(ctx, `INSERT INTO actors (atespace, name, uid, version, proto) VALUES ($1, $2, $3, $4, $5)`,
				atespace, name, actor.Metadata.Uid, actor.Metadata.Version, ab); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `INSERT INTO actor_specs (atespace, actor_name, spec) VALUES ($1, $2, $3)`,
				atespace, name, sb); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
		return nil
	})
	createWAL := walDiff(t, ctx, pool, walBeforeCreate)

	// Measure stored pg_column_size of the spec/proto column on one row to verify compression/TOAST behavior.
	var pgColBytes int
	switch layout {
	case layoutSeparateColumn, layoutSepColToast:
		_ = pool.QueryRow(ctx, `SELECT pg_column_size(spec) FROM actors LIMIT 1`).Scan(&pgColBytes)
	case layoutSeparateTable:
		_ = pool.QueryRow(ctx, `SELECT pg_column_size(spec) FROM actor_specs LIMIT 1`).Scan(&pgColBytes)
	case layoutInlineProto:
		_ = pool.QueryRow(ctx, `SELECT pg_column_size(proto) FROM actors LIMIT 1`).Scan(&pgColBytes)
	default:
		_ = pool.QueryRow(ctx, `SELECT pg_column_size(proto) FROM actor_templates LIMIT 1`).Scan(&pgColBytes)
	}

	// Update actors concurrently with per-actor mutexes to avoid optimistic version conflict retries.
	actorLocks := make([]sync.Mutex, numActors)
	walBeforeUpdate := currentWAL(t, ctx, pool)
	updateStats := runConcurrent(t, numUpdates, concurrency, func(opIdx int) error {
		idx := (opIdx * 7919) % numActors // pseudo-random spread across all rows
		actorLocks[idx].Lock()
		defer actorLocks[idx].Unlock()

		name := actorNames[idx]
		var uid string
		var version int64
		var protoBytes []byte
		if err := pool.QueryRow(ctx, `SELECT uid, version, proto FROM actors WHERE atespace = $1 AND name = $2`, atespace, name).
			Scan(&uid, &version, &protoBytes); err != nil {
			return err
		}

		var updatedBytes []byte
		if layout == layoutInlineProto {
			actor, spec, err := unmarshalInline(protoBytes)
			if err != nil {
				return err
			}
			mutateActorStatus(actor, opIdx)
			actor.Metadata.Version++
			actor.Metadata.UpdateTime = timestamppb.Now()
			updatedBytes, err = marshalInline(actor, spec)
			if err != nil {
				return err
			}
		} else {
			actor := &ateapi.Actor{}
			if err := proto.Unmarshal(protoBytes, actor); err != nil {
				return err
			}
			mutateActorStatus(actor, opIdx)
			actor.Metadata.Version++
			actor.Metadata.UpdateTime = timestamppb.Now()
			var err error
			updatedBytes, err = proto.Marshal(actor)
			if err != nil {
				return err
			}
		}

		tag, err := pool.Exec(ctx, `UPDATE actors SET version = $1, proto = $2 WHERE atespace = $3 AND name = $4 AND uid = $5 AND version = $6`,
			version+1, updatedBytes, atespace, name, uid, version)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return fmt.Errorf("expected 1 row affected, got %d", tag.RowsAffected())
		}
		return nil
	})
	updateWAL := walDiff(t, ctx, pool, walBeforeUpdate)

	// Force stats flush and read HOT update ratio + table/TOAST/index sizes.
	_, _ = pool.Exec(ctx, `SELECT pg_stat_force_next_flush()`)
	var tupUpd, tupHotUpd int64
	_ = pool.QueryRow(ctx, `SELECT COALESCE(n_tup_upd, 0), COALESCE(n_tup_hot_upd, 0) FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'actors'`, schema).
		Scan(&tupUpd, &tupHotUpd)
	var hotRatio float64
	if tupUpd > 0 {
		hotRatio = float64(tupHotUpd) / float64(tupUpd) * 100
	}
	tableBytes, toastBytes, indexBytes, totalBytes := measureSchemaSizes(t, ctx, pool, schema)

	// 3. GET FOR ROUTING (projected vs full)
	getRoutePrj := runConcurrent(t, numGetOps, concurrency, func(opIdx int) error {
		name := actorNames[opIdx%numActors]
		var protoBytes []byte
		if err := pool.QueryRow(ctx, `SELECT proto FROM actors WHERE atespace = $1 AND name = $2`, atespace, name).Scan(&protoBytes); err != nil {
			return err
		}
		if layout == layoutInlineProto {
			_, _, err := unmarshalInline(protoBytes)
			return err
		}
		out := &ateapi.Actor{}
		return proto.Unmarshal(protoBytes, out)
	})

	getRouteFul := getRoutePrj
	if layout == layoutSeparateColumn || layout == layoutSepColToast || layout == layoutSeparateTable {
		getRouteFul = runConcurrent(t, numGetOps, concurrency, func(opIdx int) error {
			name := actorNames[opIdx%numActors]
			return readFullActor(ctx, pool, layout, atespace, name)
		})
	}

	// 4. GET FOR RESUME (always needs actor + spec/template)
	getResume := runConcurrent(t, numGetOps, concurrency, func(opIdx int) error {
		name := actorNames[opIdx%numActors]
		return readFullActor(ctx, pool, layout, atespace, name)
	})

	// 5. LIST ACTORS (paginated 100 rows, projected vs full)
	listPrj := runConcurrent(t, numListOps, concurrency, func(opIdx int) error {
		startIdx := (opIdx * 23) % (numActors - listPageSize)
		last := actorNames[startIdx]
		rows, err := pool.Query(ctx, `SELECT name, proto FROM actors WHERE atespace = $1 AND name > $2 ORDER BY name LIMIT $3`,
			atespace, last, listPageSize+1)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var n string
			var pb []byte
			if err := rows.Scan(&n, &pb); err != nil {
				return err
			}
			if layout == layoutInlineProto {
				if _, _, err := unmarshalInline(pb); err != nil {
					return err
				}
			} else {
				a := &ateapi.Actor{}
				if err := proto.Unmarshal(pb, a); err != nil {
					return err
				}
			}
		}
		return rows.Err()
	})

	listFul := listPrj
	if layout == layoutSeparateColumn || layout == layoutSepColToast || layout == layoutSeparateTable {
		listFul = runConcurrent(t, numListOps, concurrency, func(opIdx int) error {
			startIdx := (opIdx * 23) % (numActors - listPageSize)
			last := actorNames[startIdx]
			var q string
			if layout == layoutSeparateColumn || layout == layoutSepColToast {
				q = `SELECT name, proto, spec FROM actors WHERE atespace = $1 AND name > $2 ORDER BY name LIMIT $3`
			} else {
				q = `SELECT a.name, a.proto, s.spec FROM actors a LEFT JOIN actor_specs s ON a.atespace = s.atespace AND a.name = s.actor_name WHERE a.atespace = $1 AND a.name > $2 ORDER BY a.name LIMIT $3`
			}
			rows, err := pool.Query(ctx, q, atespace, last, listPageSize+1)
			if err != nil {
				return err
			}
			defer rows.Close()
			for rows.Next() {
				var n string
				var pb, sb []byte
				if err := rows.Scan(&n, &pb, &sb); err != nil {
					return err
				}
				a := &ateapi.Actor{}
				if err := proto.Unmarshal(pb, a); err != nil {
					return err
				}
				s := &ateapi.ActorTemplate{}
				if err := proto.Unmarshal(sb, s); err != nil {
					return err
				}
			}
			return rows.Err()
		})
	}

	return layoutResult{
		layout:      layout,
		specLabel:   specLabel,
		specBytes:   len(sampleSpecBytes),
		pgColBytes:  pgColBytes,
		create:      createStats,
		createWAL:   createWAL,
		update:      updateStats,
		updateWAL:   updateWAL,
		hotRatio:    hotRatio,
		tableBytes:  tableBytes,
		toastBytes:  toastBytes,
		indexBytes:  indexBytes,
		totalBytes:  totalBytes,
		getRoutePrj: getRoutePrj,
		getRouteFul: getRouteFul,
		getResume:   getResume,
		listPrj:     listPrj,
		listFul:     listFul,
	}
}

func readFullActor(ctx context.Context, pool *pgxpool.Pool, layout benchLayout, atespace, name string) error {
	switch layout {
	case layoutSharedTemplate, layoutPerActorTemplate:
		var pb []byte
		if err := pool.QueryRow(ctx, `SELECT proto FROM actors WHERE atespace = $1 AND name = $2`, atespace, name).Scan(&pb); err != nil {
			return err
		}
		a := &ateapi.Actor{}
		if err := proto.Unmarshal(pb, a); err != nil {
			return err
		}
		var tb []byte
		if err := pool.QueryRow(ctx, `SELECT proto FROM actor_templates WHERE atespace = $1 AND name = $2`,
			a.ActorTemplate.Atespace, a.ActorTemplate.Name).Scan(&tb); err != nil {
			return err
		}
		tmpl := &ateapi.ActorTemplate{}
		return proto.Unmarshal(tb, tmpl)

	case layoutInlineProto:
		var pb []byte
		if err := pool.QueryRow(ctx, `SELECT proto FROM actors WHERE atespace = $1 AND name = $2`, atespace, name).Scan(&pb); err != nil {
			return err
		}
		_, _, err := unmarshalInline(pb)
		return err

	case layoutSeparateColumn, layoutSepColToast:
		var pb, sb []byte
		if err := pool.QueryRow(ctx, `SELECT proto, spec FROM actors WHERE atespace = $1 AND name = $2`, atespace, name).Scan(&pb, &sb); err != nil {
			return err
		}
		a := &ateapi.Actor{}
		if err := proto.Unmarshal(pb, a); err != nil {
			return err
		}
		s := &ateapi.ActorTemplate{}
		return proto.Unmarshal(sb, s)

	case layoutSeparateTable:
		var pb, sb []byte
		if err := pool.QueryRow(ctx, `
			SELECT a.proto, s.spec
			FROM actors a
			LEFT JOIN actor_specs s ON a.atespace = s.atespace AND a.name = s.actor_name
			WHERE a.atespace = $1 AND a.name = $2`, atespace, name).Scan(&pb, &sb); err != nil {
			return err
		}
		a := &ateapi.Actor{}
		if err := proto.Unmarshal(pb, a); err != nil {
			return err
		}
		s := &ateapi.ActorTemplate{}
		return proto.Unmarshal(sb, s)
	}
	return nil
}

func createBenchSchema(t *testing.T, ctx context.Context, pool *pgxpool.Pool, layout benchLayout) {
	t.Helper()
	var ddl string
	switch layout {
	case layoutSharedTemplate, layoutPerActorTemplate:
		ddl = `
			CREATE TABLE actors (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				PRIMARY KEY (atespace, name)
			);
			CREATE TABLE actor_templates (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				PRIMARY KEY (atespace, name)
			);`
	case layoutInlineProto:
		ddl = `
			CREATE TABLE actors (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				PRIMARY KEY (atespace, name)
			);`
	case layoutSeparateColumn:
		ddl = `
			CREATE TABLE actors (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				spec     bytea,
				PRIMARY KEY (atespace, name)
			);`
	case layoutSepColToast:
		ddl = `
			CREATE TABLE actors (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				spec     bytea,
				PRIMARY KEY (atespace, name)
			) WITH (toast_tuple_target = 512);
			ALTER TABLE actors ALTER COLUMN proto SET STORAGE MAIN;
			ALTER TABLE actors ALTER COLUMN spec SET STORAGE EXTENDED;`
	case layoutSeparateTable:
		ddl = `
			CREATE TABLE actors (
				atespace text NOT NULL,
				name     text NOT NULL,
				uid      text NOT NULL,
				version  bigint NOT NULL,
				proto    bytea NOT NULL,
				PRIMARY KEY (atespace, name)
			);
			CREATE TABLE actor_specs (
				atespace   text NOT NULL,
				actor_name text NOT NULL,
				spec       bytea NOT NULL,
				PRIMARY KEY (atespace, actor_name),
				FOREIGN KEY (atespace, actor_name) REFERENCES actors(atespace, name) ON DELETE CASCADE
			);`
	}
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatalf("create schema for %s: %v", layout, err)
	}
}

func runConcurrent(t *testing.T, totalOps, concurrency int, fn func(i int) error) opStats {
	t.Helper()
	latencies := make([]time.Duration, totalOps)
	var next atomic.Int64
	var firstErr atomic.Value

	start := time.Now()
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= totalOps {
					return
				}
				t0 := time.Now()
				if err := fn(i); err != nil {
					firstErr.CompareAndSwap(nil, err)
					return
				}
				latencies[i] = time.Since(t0)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	if v := firstErr.Load(); v != nil {
		t.Fatalf("bench op failed: %v", v)
	}

	slices.Sort(latencies)
	return opStats{
		count: totalOps,
		total: elapsed,
		p50:   latencies[totalOps*50/100],
		p95:   latencies[totalOps*95/100],
		p99:   latencies[totalOps*99/100],
		qps:   float64(totalOps) / elapsed.Seconds(),
	}
}

func currentWAL(t *testing.T, ctx context.Context, pool *pgxpool.Pool) string {
	t.Helper()
	var lsn string
	if err := pool.QueryRow(ctx, `SELECT pg_current_wal_lsn()::text`).Scan(&lsn); err != nil {
		t.Fatalf("pg_current_wal_lsn: %v", err)
	}
	return lsn
}

func walDiff(t *testing.T, ctx context.Context, pool *pgxpool.Pool, startLSN string) int64 {
	t.Helper()
	var diff int64
	if err := pool.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), $1::pg_lsn)::bigint`, startLSN).Scan(&diff); err != nil {
		t.Fatalf("pg_wal_lsn_diff: %v", err)
	}
	return diff
}

func measureSchemaSizes(t *testing.T, ctx context.Context, pool *pgxpool.Pool, schema string) (tableBytes, toastBytes, indexBytes, totalBytes int64) {
	t.Helper()
	err := pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(pg_relation_size(c.oid)), 0)::bigint,
			COALESCE(SUM(CASE WHEN c.reltoastrelid <> 0 THEN pg_total_relation_size(c.reltoastrelid) ELSE 0 END), 0)::bigint,
			COALESCE(SUM(pg_indexes_size(c.oid)), 0)::bigint,
			COALESCE(SUM(pg_total_relation_size(c.oid)), 0)::bigint
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relkind = 'r'`, schema).
		Scan(&tableBytes, &toastBytes, &indexBytes, &totalBytes)
	if err != nil {
		t.Fatalf("measureSchemaSizes: %v", err)
	}
	return
}

func newMetadata(atespace, name string) *ateapi.ResourceMetadata {
	now := timestamppb.Now()
	return &ateapi.ResourceMetadata{
		Atespace:   atespace,
		Name:       name,
		Uid:        uuid.NewString(),
		Version:    1,
		CreateTime: now,
		UpdateTime: now,
	}
}

func makeRealisticActor(atespace, name, tmplName string) *ateapi.Actor {
	return &ateapi.Actor{
		Metadata: newMetadata(atespace, name),
		ActorTemplate: &ateapi.ObjectRef{
			Atespace: atespace,
			Name:     tmplName,
		},
		Status: &ateapi.ActorStatus{
			State:                  ateapi.ActorState_ACTOR_STATE_SUSPENDED,
			LastAssignedGeneration: 1,
			Snapshots: []*ateapi.Snapshot{
				{
					Uuid:       uuid.NewString(),
					Generation: 1,
					Locality:   "gke-substrate-worker-pool-node-01",
					DurableSnapshot: &ateapi.SnapshotStorage{
						State: ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
						Object: &ateapi.ObjectSnapshot{
							SnapshotUri: fmt.Sprintf("gs://substrate-snapshots-prod/atespaces/%s/actors/%s/snap-0001.tar.zst", atespace, name),
						},
					},
				},
			},
		},
	}
}

func mutateActorStatus(actor *ateapi.Actor, opIdx int) {
	if actor.Status == nil {
		actor.Status = &ateapi.ActorStatus{}
	}
	if opIdx%2 == 0 {
		actor.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
		actor.Status.WorkerAssignment = &ateapi.WorkerAssignment{
			Worker:          &ateapi.ObjectRef{Name: fmt.Sprintf("worker-uid-%04d", opIdx%200)},
			WorkerNamespace: "ate-system",
			WorkerPool:      "pool-a",
			WorkerPod:       fmt.Sprintf("worker-pool-a-%04d", opIdx%200),
			WorkerEpoch:     int64(opIdx + 1),
		}
	} else {
		actor.Status.State = ateapi.ActorState_ACTOR_STATE_SUSPENDED
		actor.Status.WorkerAssignment = nil
		actor.Status.LastAssignedGeneration++
		if len(actor.Status.Snapshots) > 0 {
			actor.Status.Snapshots[0].Uuid = fmt.Sprintf("snap-%08d-%08x", opIdx, opIdx*2654435761)
			actor.Status.Snapshots[0].Generation = actor.Status.LastAssignedGeneration
		}
	}
}

// makeRealisticSpec builds an ActorTemplate (carrying only ActorSpec fields) with
// realistic, non-trivially-compressible content close to targetBytes.
func makeRealisticSpec(seed, targetBytes int) *ateapi.ActorTemplate {
	rng := rand.New(rand.NewPCG(uint64(seed+1), uint64(targetBytes)))
	randHex := func(n int) string {
		const hexChars = "0123456789abcdef"
		b := make([]byte, n)
		for i := range b {
			b[i] = hexChars[rng.IntN(len(hexChars))]
		}
		return string(b)
	}

	tmpl := &ateapi.ActorTemplate{
		Resources: &ateapi.ResourceRequirements{
			Limits: &ateapi.Resources{
				CpuMillicores: 2000,
				MemoryBytes:   4 * 1024 * 1024 * 1024,
			},
		},
		SnapshotConfig: &ateapi.SnapshotConfig{
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{
				Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED,
			},
		},
		Containers: []*ateapi.Container{
			{
				Name:    "agent-main",
				Image:   "us-docker.pkg.dev/substrate-prod/agents/runtime@sha256:" + randHex(64),
				Command: []string{"/usr/local/bin/agent-runner"},
				Args:    []string{"--port=8080", "--mode=sandbox", "--session=" + randHex(16)},
				Env: []*ateapi.EnvVar{
					{Name: "MODEL_ENDPOINT", Value: "https://api.internal.example.com/v1/models/" + randHex(12)},
					{Name: "TRACE_ID", Value: randHex(32)},
				},
			},
		},
	}

	// Add realistic env vars & volume mounts until marshaled size reaches targetBytes.
	envIdx := 0
	for {
		b, _ := proto.Marshal(tmpl)
		if len(b) >= targetBytes-40 {
			break
		}
		// Add a second/third container for larger specs so it mirrors multi-container workloads.
		if len(tmpl.Containers) == 1 && len(b) > 1200 {
			tmpl.Containers = append(tmpl.Containers, &ateapi.Container{
				Name:    "sidecar-tools",
				Image:   "us-docker.pkg.dev/substrate-prod/agents/tools@sha256:" + randHex(64),
				Command: []string{"/bin/tools-daemon"},
				Args:    []string{"--listen=127.0.0.1:9090", "--token=" + randHex(24)},
			})
			continue
		}
		c := tmpl.Containers[envIdx%len(tmpl.Containers)]
		c.Env = append(c.Env, &ateapi.EnvVar{
			Name:  fmt.Sprintf("CFG_%02d_%s", envIdx, strings.ToUpper(randHex(6))),
			Value: fmt.Sprintf("https://storage.example.com/bucket-%s/obj/%s?sig=%s", randHex(8), randHex(16), randHex(24)),
		})
		envIdx++
	}
	return tmpl
}

func marshalInline(actor *ateapi.Actor, spec *ateapi.ActorTemplate) ([]byte, error) {
	ab, err := proto.Marshal(actor)
	if err != nil {
		return nil, err
	}
	sb, err := proto.Marshal(spec)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 4+len(ab)+len(sb))
	binary.BigEndian.PutUint32(out[:4], uint32(len(ab)))
	copy(out[4:], ab)
	copy(out[4+len(ab):], sb)
	return out, nil
}

func unmarshalInline(blob []byte) (*ateapi.Actor, *ateapi.ActorTemplate, error) {
	if len(blob) < 4 {
		return nil, nil, fmt.Errorf("short inline blob")
	}
	alen := int(binary.BigEndian.Uint32(blob[:4]))
	if 4+alen > len(blob) {
		return nil, nil, fmt.Errorf("corrupt inline blob")
	}
	a := &ateapi.Actor{}
	if err := proto.Unmarshal(blob[4:4+alen], a); err != nil {
		return nil, nil, err
	}
	s := &ateapi.ActorTemplate{}
	if err := proto.Unmarshal(blob[4+alen:], s); err != nil {
		return nil, nil, err
	}
	return a, s, nil
}

func printBenchSummary(t *testing.T, results []layoutResult, numActors, numUpdates, numGetOps, numListOps int) {
	var sb strings.Builder
	fmt.Fprintf(&sb, "\n=== Stage 1 Postgres Benchmark (actors=%d, updates=%d, gets=%d, lists=%d, conc=16) ===\n",
		numActors, numUpdates, numGetOps, numListOps)

	fmt.Fprintf(&sb, "\n--- WRITE PATH: Create & UpdateStatus (WAL, Latency, Bloat, HOT%%) ---\n")
	fmt.Fprintf(&sb, "%-6s %-16s %6s %6s | %7s %7s %7s | %7s %7s %7s %6s | %6s %6s %6s %6s\n",
		"Size", "Layout", "SpecB", "PgColB",
		"CrQPS", "CrP99", "CrWAL",
		"UpQPS", "UpP99", "UpWAL", "HOT%",
		"TblMB", "TstMB", "IdxMB", "TotMB")
	for _, r := range results {
		fmt.Fprintf(&sb, "%-6s %-16s %6d %6d | %7.0f %7s %6.1fM | %7.0f %7s %6.1fM %5.1f%% | %6.1f %6.1f %6.1f %6.1f\n",
			r.specLabel, r.layout, r.specBytes, r.pgColBytes,
			r.create.qps, fmtDur(r.create.p99), float64(r.createWAL)/(1024*1024),
			r.update.qps, fmtDur(r.update.p99), float64(r.updateWAL)/(1024*1024), r.hotRatio,
			float64(r.tableBytes)/(1024*1024), float64(r.toastBytes)/(1024*1024),
			float64(r.indexBytes)/(1024*1024), float64(r.totalBytes)/(1024*1024))
	}

	fmt.Fprintf(&sb, "\n--- READ PATH: GetForRouting, GetForResume, ListActors (Projected vs Full) ---\n")
	fmt.Fprintf(&sb, "%-6s %-16s | %7s %7s | %7s %7s | %7s %7s | %7s %7s | %7s %7s\n",
		"Size", "Layout",
		"RtPrjQ", "RtPrj99",
		"RtFulQ", "RtFul99",
		"ResQPS", "ResP99",
		"LsPrjQ", "LsPrj99",
		"LsFulQ", "LsFul99")
	for _, r := range results {
		fmt.Fprintf(&sb, "%-6s %-16s | %7.0f %7s | %7.0f %7s | %7.0f %7s | %7.0f %7s | %7.0f %7s\n",
			r.specLabel, r.layout,
			r.getRoutePrj.qps, fmtDur(r.getRoutePrj.p99),
			r.getRouteFul.qps, fmtDur(r.getRouteFul.p99),
			r.getResume.qps, fmtDur(r.getResume.p99),
			r.listPrj.qps, fmtDur(r.listPrj.p99),
			r.listFul.qps, fmtDur(r.listFul.p99))
	}

	t.Log(sb.String())
}

func fmtDur(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%dµs", d.Microseconds())
	}
	return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000.0)
}
