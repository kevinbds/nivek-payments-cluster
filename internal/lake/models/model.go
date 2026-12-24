// Package models builds the silver and gold tables from SQL.
//
// A model is a file with one SELECT and a header, see lake/README.md. The query
// pod computes it and writes Parquet files, the tests of the model run on those
// files, and only then a commit makes them part of the table. A bad batch
// never becomes visible.
package models

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"slices"
	"strings"
)

// Column is a column with its type in DuckDB.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
	Doc  string `json:"doc,omitempty"`
}

// Test selects rows that must not exist.
type Test struct {
	Name string `json:"name"`
	SQL  string `json:"-"`
}

// Model is one table and the statement that defines it.
type Model struct {
	Name        string // <namespace>.<name>
	Description string
	SQL         string
	// Merge keeps the last version of each key and only reads what is new.
	// Otherwise the table is written from scratch each time.
	Merge     bool
	Key       []string
	Version   string
	Partition string // a column whose day partitions the table, or empty
	Sources   []string
	Declared  map[string][]Column // columns that the sources outside of the models must have
	Docs      map[string]string
	Tests     []Test
	Hash      string // changes with anything that may change the rows

	refers []string // other models that its tests read
}

var (
	tableName = regexp.MustCompile(`\b(?:bronze|silver|gold)\.[a-z0-9_]+\b`)
	comment   = regexp.MustCompile(`--[^\n]*`)
	setting   = regexp.MustCompile(`^-- ([a-z_]+)(?: ([\w.]+))?: (.+)$`)
	column    = regexp.MustCompile(`^(\w+) ([A-Z][A-Z ]*(?:\(\d+, ?\d+\))?)$`)
	byDay     = regexp.MustCompile(`^day\((\w+)\)$`)
	word      = regexp.MustCompile(`^\w+$`)
)

// Load reads every models/<namespace>/<name>.sql and returns them in an order
// in which they can be built.
func Load(files fs.FS) ([]*Model, error) {
	names, err := fs.Glob(files, "models/*/*.sql")
	if err != nil {
		return nil, err
	}
	var models []*Model
	for _, name := range names {
		text, err := fs.ReadFile(files, name)
		if err != nil {
			return nil, err
		}
		m, err := parse(path.Base(path.Dir(name))+"."+strings.TrimSuffix(path.Base(name), ".sql"), string(text))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		models = append(models, m)
	}
	return order(models)
}

func parse(name, text string) (*Model, error) {
	m := &Model{Name: name, Declared: map[string][]Column{}, Docs: map[string]string{}}
	head, statement := split(text)
	m.SQL = strings.TrimSpace(statement)
	sum := sha256.Sum256([]byte(m.SQL))
	var about []string
	materialized := ""
	var unique [][]string
	for _, line := range head {
		s := setting.FindStringSubmatch(line)
		if s == nil {
			if line != "--" {
				about = append(about, strings.TrimPrefix(line, "-- "))
			}
			continue
		}
		key, arg, value := s[1], s[2], s[3]
		// Only the header tells how the rows are stored.
		if slices.Contains([]string{"materialized", "key", "version", "partition", "source"}, key) {
			sum = sha256.Sum256(append(sum[:], line...))
		}
		switch list := words(value); key {
		case "materialized":
			materialized = value
		case "key":
			m.Key = list
		case "version":
			m.Version = value
		case "partition":
			day := byDay.FindStringSubmatch(value)
			if day == nil {
				return nil, fmt.Errorf("partition %q: only day(<column>) is supported", value)
			}
			m.Partition = day[1]
		case "source":
			for _, c := range list {
				col := column.FindStringSubmatch(c)
				if col == nil {
					return nil, fmt.Errorf("source %s: %q is not a column with a type", arg, c)
				}
				m.Declared[arg] = append(m.Declared[arg], Column{Name: col[1], Type: col[2]})
			}
		case "column":
			m.Docs[arg] = value
		case "unique":
			unique = append(unique, list)
		case "not_null":
			for _, c := range list {
				m.test("not_null("+c+")", fmt.Sprintf("select 1 from %s where %s is null", name, c))
			}
		case "accepted_values":
			m.test("accepted_values("+arg+")", fmt.Sprintf("select 1 from %s where %s not in ('%s')", name, arg, strings.Join(list, "', '")))
		case "relationships":
			i := strings.LastIndexByte(value, '.')
			if i < 0 || !tableName.MatchString(value[:i]) {
				return nil, fmt.Errorf("relationships %s: %q is not a column of a table", arg, value)
			}
			m.test("relationships("+arg+")", fmt.Sprintf("select 1 from %s x where x.%s is not null and not exists (from %s y where y.%s = x.%s)", name, arg, value[:i], value[i+1:], arg))
		case "test":
			m.test(arg, value)
		default:
			return nil, fmt.Errorf("unknown setting %q in the header", key)
		}
	}
	m.Description = strings.Join(about, " ")
	m.Hash = hex.EncodeToString(sum[:8])
	switch materialized {
	case "merge":
		if m.Merge = true; len(m.Key) == 0 || m.Version == "" {
			return nil, errors.New("a merge needs a key and a version")
		}
		for _, c := range append([]string{m.Version}, m.Key...) {
			if !word.MatchString(c) {
				return nil, fmt.Errorf("%q is not a column", c)
			}
			m.test("not_null("+c+")", fmt.Sprintf("select 1 from %s where %s is null", name, c))
		}
		unique = append(unique, m.Key)
	case "table":
		if len(m.Key) > 0 || m.Version != "" {
			return nil, errors.New("key and version are for a merge; use unique to test a table")
		}
	default:
		return nil, errors.New("the header must say \"materialized: merge\" or \"materialized: table\"")
	}
	for _, list := range unique {
		k := strings.Join(list, ", ")
		m.test("unique("+k+")", fmt.Sprintf("select 1 from %s group by %s having count(*) > 1", name, k))
	}

	m.Sources = tablesIn(m.SQL)
	for _, t := range m.Tests {
		for _, other := range tablesIn(t.SQL) {
			if other != name && !slices.Contains(m.Sources, other) && !slices.Contains(m.refers, other) {
				m.refers = append(m.refers, other)
			}
		}
	}
	for declared := range m.Declared {
		if !slices.Contains(m.Sources, declared) {
			return nil, fmt.Errorf("source %s is not used", declared)
		}
	}
	switch {
	case len(m.Sources) == 0:
		return nil, errors.New("the statement reads no table")
	case slices.Contains(m.Sources, name):
		return nil, errors.New("the statement reads its own table")
	case m.Merge && len(m.Sources) != 1:
		// Which rows are new is only clear with one source.
		return nil, errors.New("a merge reads exactly one table")
	}
	return m, nil
}

func (m *Model) test(name, sql string) { m.Tests = append(m.Tests, Test{name, sql}) }

// split separates the comments at the top from the statement. A line of the
// header that starts with "--    " continues the one before.
func split(text string) (head []string, statement string) {
	for {
		line, rest, _ := strings.Cut(text, "\n")
		if !strings.HasPrefix(line, "--") {
			return head, text
		}
		if more, ok := strings.CutPrefix(line, "--    "); ok && len(head) > 0 {
			head[len(head)-1] += " " + strings.TrimSpace(more)
		} else {
			head = append(head, strings.TrimSpace(line))
		}
		text = rest
	}
}

func words(list string) []string {
	out := strings.Split(list, ",")
	for i := range out {
		out[i] = strings.TrimSpace(out[i])
	}
	return out
}

func tablesIn(sql string) []string {
	found := tableName.FindAllString(comment.ReplaceAllString(sql, ""), -1)
	slices.Sort(found)
	return slices.Compact(found)
}

// order puts every model after the ones it reads. Within that it goes by name.
func order(models []*Model) ([]*Model, error) {
	byName := map[string]*Model{}
	for _, m := range models {
		byName[m.Name] = m
	}
	var out []*Model
	visiting := map[string]bool{}
	var visit func(m *Model) error
	visit = func(m *Model) error {
		if slices.Contains(out, m) {
			return nil
		}
		if visiting[m.Name] {
			return fmt.Errorf("%s depends on itself", m.Name)
		}
		visiting[m.Name] = true
		for _, name := range slices.Concat(m.Sources, m.refers) {
			switch dep := byName[name]; {
			case dep != nil:
				if err := visit(dep); err != nil {
					return err
				}
			case !strings.HasPrefix(name, "bronze."):
				return fmt.Errorf("%s reads %s, which has no model", m.Name, name)
			case len(m.Declared[name]) == 0:
				return fmt.Errorf("%s does not declare the columns of %s", m.Name, name)
			}
		}
		out = append(out, m)
		return nil
	}
	slices.SortFunc(models, func(a, b *Model) int { return strings.Compare(b.Name, a.Name) })
	for _, m := range models {
		if err := visit(m); err != nil {
			return nil, err
		}
	}
	return out, nil
}
