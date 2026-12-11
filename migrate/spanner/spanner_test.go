package spanner

import (
	"reflect"
	"testing"
)

func TestSplitDDL_preservesStatementsWithComments(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "leading line comment before statement",
			in: `
-- Create the main table
CREATE TABLE foo (
    id STRING(36) NOT NULL, -- inline comment
    note STRING(64) DEFAULT ('-- not a comment; still literal')
) PRIMARY KEY (id);

/* Block comment with ; semicolon */
CREATE INDEX foo_note_idx ON foo (note);
-- trailing comment only
`,
			want: []string{
				"CREATE TABLE foo (\n    id STRING(36) NOT NULL, \n    note STRING(64) DEFAULT ('-- not a comment; still literal')\n) PRIMARY KEY (id)",
				"CREATE INDEX foo_note_idx ON foo (note)",
			},
		},
		{
			name: "comment only file",
			in:   "-- nothing here\n/* still nothing */",
			want: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := splitDDL(tc.in)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("splitDDL() = %#v, want %#v", got, tc.want)
			}
		})
	}
}

func TestParseDatabasePath(t *testing.T) {
	t.Parallel()

	p, i, d, err := parseDatabasePath("projects/demo/instances/inst1/databases/db1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p != "demo" || i != "inst1" || d != "db1" {
		t.Fatalf("got (%q,%q,%q)", p, i, d)
	}

	for _, bad := range []string{"", "projects/p/instances/i", "projects//instances/i/databases/d"} {
		if _, _, _, err := parseDatabasePath(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
