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

// Command pgseed loads suspended Actors into ate-api-server's PostgreSQL
// database for a control plane benchmark. See package benchseed.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/cmd/ateapi/internal/benchseed"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PGSEED_DSN"), "PostgreSQL connection string. Defaults to $PGSEED_DSN.")
	schema := flag.String("schema", "substrate", "Schema that holds ate-api-server's tables.")
	atespace := flag.String("atespace", "benchmark", "Atespace to seed into, created if missing.")
	mode := flag.String("mode", string(benchseed.SelfContained), "Where an Actor's spec comes from: shared_template, per_actor_template or self_contained.")
	actors := flag.Int("actors", 1000000, "Actors to seed.")
	templates := flag.Int("templates", 0, "ActorTemplates to seed in mode per_actor_template. 0 seeds one per Actor.")
	specBytes := flag.Int("spec-bytes", 1536, "Encoded size each spec is padded to.")
	prefix := flag.String("prefix", "dormant-", "Actor name prefix, followed by a nine-digit index.")
	selector := flag.String("worker-selector", "workload=benchmark-worker", "Worker selector of the seeded specs, as key=value.")
	flag.Parse()

	key, value, ok := strings.Cut(*selector, "=")
	if !ok || key == "" {
		log.Fatalf("--worker-selector must be key=value, got %q", *selector)
	}
	if *dsn == "" {
		log.Fatal("--dsn or PGSEED_DSN is required")
	}
	ctx := context.Background()
	cfg, err := pgx.ParseConfig(*dsn)
	if err != nil {
		log.Fatalf("parsing the connection string: %v", err)
	}
	cfg.RuntimeParams["search_path"] = *schema
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		log.Fatalf("connecting: %v", err)
	}
	defer conn.Close(ctx)

	res, err := benchseed.Seed(ctx, conn, benchseed.Options{
		Atespace:       *atespace,
		Mode:           benchseed.Mode(*mode),
		Actors:         *actors,
		Templates:      *templates,
		SpecBytes:      *specBytes,
		Prefix:         *prefix,
		WorkerSelector: map[string]string{key: value},
		Logf:           log.Printf,
	})
	if err != nil {
		log.Fatalf("seeding: %v", err)
	}
	// One line of JSON on stdout, for whoever collects the run's results.
	fmt.Println(res)
}
