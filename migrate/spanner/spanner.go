// Package spanner applies ordered DDL files to a Cloud Spanner database.
// Goose is not used — Spanner schema changes go through the Database Admin API.
package spanner

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"sort"
	"strings"
	"time"

	gspanner "cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	instance "cloud.google.com/go/spanner/admin/instance/apiv1"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const versionTable = "chassis_schema_migrations"

// EnsureDatabase ensures the Spanner instance and database identified by
// databasePath (projects/{p}/instances/{i}/databases/{d}) exist, creating them
// if missing. Particularly useful for the Spanner emulator and ephemeral test
// environments. Idempotent when the instance or database already exists.
func EnsureDatabase(ctx context.Context, databasePath string, log *slog.Logger) error {
	project, instanceID, databaseID, err := parseDatabasePath(databasePath)
	if err != nil {
		return err
	}
	if log == nil {
		log = slog.Default()
	}
	log = log.With("component", "migrate/spanner")

	instName := fmt.Sprintf("projects/%s/instances/%s", project, instanceID)
	instClient, err := instance.NewInstanceAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("migrate/spanner: instance admin client: %w", err)
	}
	defer func() { _ = instClient.Close() }()

	if _, err := instClient.GetInstance(ctx, &instancepb.GetInstanceRequest{Name: instName}); err != nil {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("migrate/spanner: get instance %s: %w", instName, err)
		}
		configName := fmt.Sprintf("projects/%s/instanceConfigs/regional-us-central1", project)
		if os.Getenv("SPANNER_EMULATOR_HOST") != "" {
			configName = fmt.Sprintf("projects/%s/instanceConfigs/emulator-config", project)
		}
		op, err := instClient.CreateInstance(ctx, &instancepb.CreateInstanceRequest{
			Parent:     fmt.Sprintf("projects/%s", project),
			InstanceId: instanceID,
			Instance: &instancepb.Instance{
				Name:        instName,
				Config:      configName,
				DisplayName: instanceID,
				NodeCount:   1,
			},
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("migrate/spanner: create instance %s: %w", instName, err)
		}
		if err == nil {
			waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			_, waitErr := op.Wait(waitCtx)
			cancel()
			if waitErr != nil && status.Code(waitErr) != codes.AlreadyExists {
				return fmt.Errorf("migrate/spanner: wait create instance %s: %w", instName, waitErr)
			}
			log.Info("created spanner instance", "instance", instName)
		}
	}

	dbClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("migrate/spanner: database admin client: %w", err)
	}
	defer func() { _ = dbClient.Close() }()

	if _, err := dbClient.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: databasePath}); err != nil {
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("migrate/spanner: get database %s: %w", databasePath, err)
		}
		op, err := dbClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
			Parent:          instName,
			CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", databaseID),
		})
		if err != nil && status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("migrate/spanner: create database %s: %w", databasePath, err)
		}
		if err == nil {
			waitCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			_, waitErr := op.Wait(waitCtx)
			cancel()
			if waitErr != nil && status.Code(waitErr) != codes.AlreadyExists {
				return fmt.Errorf("migrate/spanner: wait create database %s: %w", databasePath, waitErr)
			}
			log.Info("created spanner database", "database", databasePath)
		}
	}

	return nil
}

func parseDatabasePath(databasePath string) (project, instanceID, databaseID string, err error) {
	parts := strings.Split(databasePath, "/")
	if len(parts) != 6 ||
		parts[0] != "projects" || parts[1] == "" ||
		parts[2] != "instances" || parts[3] == "" ||
		parts[4] != "databases" || parts[5] == "" {
		return "", "", "", fmt.Errorf("migrate/spanner: invalid database path %q (want projects/{p}/instances/{i}/databases/{d})", databasePath)
	}
	return parts[1], parts[3], parts[5], nil
}

// Up applies pending *.sql files from migrationsFS (sorted by name).
// databasePath is projects/.../instances/.../databases/...
// Each file may contain multiple DDL statements separated by semicolons.
func Up(ctx context.Context, databasePath string, migrationsFS fs.FS, dir string, log *slog.Logger) error {
	if databasePath == "" {
		return fmt.Errorf("migrate/spanner: database is required")
	}
	if migrationsFS == nil {
		return fmt.Errorf("migrate/spanner: migrations FS is required")
	}
	if dir == "" {
		dir = "."
	}
	if log == nil {
		log = slog.Default()
	}
	log = log.With("component", "migrate/spanner")

	files, err := loadFiles(migrationsFS, dir)
	if err != nil {
		return err
	}

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("migrate/spanner: admin client: %w", err)
	}
	defer func() { _ = adminClient.Close() }()

	dataClient, err := gspanner.NewClient(ctx, databasePath)
	if err != nil {
		return fmt.Errorf("migrate/spanner: data client: %w", err)
	}
	defer dataClient.Close()

	if err := ensureVersionTable(ctx, adminClient, databasePath, log); err != nil {
		return err
	}

	applied, err := listApplied(ctx, dataClient)
	if err != nil {
		return err
	}

	for _, f := range files {
		if applied[f.name] {
			continue
		}
		stmts := splitDDL(f.body)
		if len(stmts) == 0 {
			continue
		}
		op, err := adminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
			Database:   databasePath,
			Statements: stmts,
		})
		if err != nil {
			if alreadyExists(err) {
				if ok, checkErr := isApplied(ctx, dataClient, f.name); checkErr == nil && ok {
					log.Info("already applied concurrently", "version", f.name)
					continue
				}
			}
			return fmt.Errorf("migrate/spanner: apply %s: %w", f.name, err)
		}
		waitCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		err = op.Wait(waitCtx)
		cancel()
		if err != nil {
			if alreadyExists(err) {
				if ok, checkErr := isApplied(ctx, dataClient, f.name); checkErr == nil && ok {
					log.Info("already applied concurrently", "version", f.name)
					continue
				}
			}
			return fmt.Errorf("migrate/spanner: wait %s: %w", f.name, err)
		}
		if err := recordApplied(ctx, dataClient, f.name); err != nil {
			if alreadyExists(err) {
				log.Info("already recorded concurrently", "version", f.name)
				continue
			}
			return fmt.Errorf("migrate/spanner: record %s: %w", f.name, err)
		}
		log.Info("applied", "version", f.name)
	}
	return nil
}

type fileDDL struct {
	name string
	body string
}

func loadFiles(migrationsFS fs.FS, dir string) ([]fileDDL, error) {
	entries, err := fs.ReadDir(migrationsFS, dir)
	if err != nil {
		return nil, fmt.Errorf("migrate/spanner: read dir: %w", err)
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	out := make([]fileDDL, 0, len(names))
	for _, name := range names {
		raw, err := fs.ReadFile(migrationsFS, path.Join(dir, name))
		if err != nil {
			return nil, err
		}
		out = append(out, fileDDL{name: name, body: string(raw)})
	}
	return out, nil
}

// splitDDL strips SQL comments (-- and /* ... */) outside of quoted literals
// and splits DDL text on semicolons.
func splitDDL(s string) []string {
	var (
		out     []string
		buf     strings.Builder
		quote   byte // 0, '\'', '"', or '`'
		inLine  bool
		inBlock bool
		escaped bool
		n       = len(s)
	)

	flush := func() {
		stmt := strings.TrimSpace(buf.String())
		if stmt != "" {
			out = append(out, stmt)
		}
		buf.Reset()
	}

	for i := 0; i < n; i++ {
		c := s[i]

		if inLine {
			if c == '\n' {
				inLine = false
				buf.WriteByte('\n')
			}
			continue
		}

		if inBlock {
			if c == '*' && i+1 < n && s[i+1] == '/' {
				inBlock = false
				i++
			}
			continue
		}

		if quote != 0 {
			buf.WriteByte(c)
			if escaped {
				escaped = false
				continue
			}
			if c == '\\' && quote != '`' {
				escaped = true
				continue
			}
			if c == quote {
				quote = 0
			}
			continue
		}

		if c == '-' && i+1 < n && s[i+1] == '-' {
			inLine = true
			i++
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			inBlock = true
			i++
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
			buf.WriteByte(c)
			continue
		}
		if c == ';' {
			flush()
			continue
		}
		buf.WriteByte(c)
	}
	flush()
	return out
}

func ensureVersionTable(ctx context.Context, admin *database.DatabaseAdminClient, databasePath string, log *slog.Logger) error {
	op, err := admin.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database: databasePath,
		Statements: []string{`CREATE TABLE chassis_schema_migrations (
  version STRING(128) NOT NULL,
  applied_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true)
) PRIMARY KEY (version)`},
	})
	if err != nil {
		if alreadyExists(err) {
			return nil
		}
		return fmt.Errorf("migrate/spanner: create version table: %w", err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	if err := op.Wait(waitCtx); err != nil {
		if alreadyExists(err) {
			return nil
		}
		return err
	}
	log.Info("ensured version table", "table", versionTable)
	return nil
}

func listApplied(ctx context.Context, client *gspanner.Client) (map[string]bool, error) {
	iter := client.Single().Query(ctx, gspanner.Statement{
		SQL: `SELECT version FROM chassis_schema_migrations`,
	})
	defer iter.Stop()
	out := map[string]bool{}
	if err := iter.Do(func(row *gspanner.Row) error {
		var v string
		if err := row.Columns(&v); err != nil {
			return err
		}
		out[v] = true
		return nil
	}); err != nil {
		return nil, fmt.Errorf("migrate/spanner: list versions: %w", err)
	}
	return out, nil
}

func isApplied(ctx context.Context, client *gspanner.Client, version string) (bool, error) {
	applied, err := listApplied(ctx, client)
	if err != nil {
		return false, err
	}
	return applied[version], nil
}

func recordApplied(ctx context.Context, client *gspanner.Client, version string) error {
	_, err := client.Apply(ctx, []*gspanner.Mutation{
		gspanner.Insert(versionTable, []string{"version", "applied_at"}, []any{version, gspanner.CommitTimestamp}),
	})
	return err
}

func alreadyExists(err error) bool {
	if err == nil {
		return false
	}
	if status.Code(err) == codes.AlreadyExists {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, "Duplicate name") ||
		strings.Contains(msg, "Already exists") ||
		strings.Contains(msg, "already exists")
}
