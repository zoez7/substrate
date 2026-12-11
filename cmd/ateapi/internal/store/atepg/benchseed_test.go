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
	"fmt"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/benchseed"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

// TestBenchseed seeds Actors with benchseed and uses them through the store,
// to check that the store reads what benchseed wrote and treats it as its
// own: a status change must not rewrite a seeded Actor's actors row.
func TestBenchseed(t *testing.T) {
	const (
		actors    = 300
		specBytes = 1536
		atespace  = "bench"
		prefix    = "dormant-"
	)
	for _, tc := range []struct {
		mode          benchseed.Mode
		templates     int
		wantTemplates int
		wantDistinct  int64
	}{
		{mode: benchseed.SharedTemplate, wantTemplates: 1},
		{mode: benchseed.PerActorTemplate, wantTemplates: actors, wantDistinct: actors},
		{mode: benchseed.PerActorTemplate, templates: 7, wantTemplates: 7, wantDistinct: 7},
		{mode: benchseed.SelfContained, wantDistinct: actors},
	} {
		t.Run(fmt.Sprintf("%s/templates=%d", tc.mode, tc.templates), func(t *testing.T) {
			s := setupPostgresPersistence(t)
			ctx := t.Context()
			conn, err := s.pool.Acquire(ctx)
			if err != nil {
				t.Fatalf("acquiring a connection: %v", err)
			}
			defer conn.Release()

			res, err := benchseed.Seed(ctx, conn.Conn(), benchseed.Options{
				Atespace:       atespace,
				Mode:           tc.mode,
				Actors:         actors,
				Templates:      tc.templates,
				SpecBytes:      specBytes,
				Prefix:         prefix,
				WorkerSelector: map[string]string{"workload": "benchmark-worker"},
				BatchSize:      100,
			})
			if err != nil {
				t.Fatalf("Seed failed: %v", err)
			}
			if res.Templates != tc.wantTemplates || res.DistinctSpecs != tc.wantDistinct {
				t.Errorf("Seed reported %d templates and %d distinct specs, want %d and %d",
					res.Templates, res.DistinctSpecs, tc.wantTemplates, tc.wantDistinct)
			}
			var storedTemplates int
			if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM actor_templates WHERE atespace = $1`, atespace).Scan(&storedTemplates); err != nil {
				t.Fatalf("counting templates: %v", err)
			}
			if storedTemplates != tc.wantTemplates {
				t.Errorf("actor_templates holds %d rows, want %d", storedTemplates, tc.wantTemplates)
			}

			for i := range actors {
				ref := resources.ActorRef{Atespace: atespace, Name: benchseed.ActorName(prefix, i)}
				actor, err := s.GetActor(ctx, ref)
				if err != nil {
					t.Fatalf("GetActor(%s) failed: %v", ref, err)
				}
				if got := actor.GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
					t.Fatalf("actor %s state = %v, want SUSPENDED", ref, got)
				}
				spec := actor.GetSpec()
				if tc.mode != benchseed.SelfContained {
					if spec != nil {
						t.Fatalf("actor %s carries a spec in mode %s", ref, tc.mode)
					}
					tmpl, err := s.GetActorTemplate(ctx, resources.ActorTemplateRefFromObjectRef(actor.GetActorTemplate()))
					if err != nil {
						t.Fatalf("GetActorTemplate for actor %s failed: %v", ref, err)
					}
					// The part of a template that an Actor's spec holds.
					spec = &ateapi.ActorSpec{
						Containers:     tmpl.GetContainers(),
						Volumes:        tmpl.GetVolumes(),
						SnapshotConfig: tmpl.GetSnapshotConfig(),
						Resources:      tmpl.GetResources(),
					}
				}
				if size := proto.Size(spec); size < specBytes || size > specBytes+64 {
					t.Fatalf("actor %s has a spec of %d bytes, want about %d", ref, size, specBytes)
				}
				if _, err := s.UpdateActor(ctx, ref, store.PreconditionFrom(actor), func(toUpdate *ateapi.Actor) error {
					toUpdate.Status.State = ateapi.ActorState_ACTOR_STATE_RUNNING
					return nil
				}); err != nil {
					t.Fatalf("UpdateActor(%s) failed: %v", ref, err)
				}
			}

			if !res.SplitStatus {
				return
			}
			// The store bumps the actors row's version when it writes it.
			var rewritten int
			if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM actors WHERE atespace = $1 AND version <> 1`, atespace).Scan(&rewritten); err != nil {
				t.Fatalf("counting rewritten actors rows: %v", err)
			}
			if rewritten != 0 {
				t.Errorf("a status change rewrote the actors row of %d of %d seeded actors", rewritten, actors)
			}
		})
	}
}
