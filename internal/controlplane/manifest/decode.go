package manifest

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Problem is one thing wrong with a manifest, and where it is.
type Problem struct {
	Document int    `json:"document"`
	Object   string `json:"object,omitempty"` // Kind/name
	Line     int    `json:"line"`
	Path     string `json:"path,omitempty"`
	Message  string `json:"message"`
}

func (p Problem) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "document %d", p.Document)
	if p.Object != "" {
		fmt.Fprintf(&b, " (%s)", p.Object)
	}
	fmt.Fprintf(&b, ", line %d: ", p.Line)
	if p.Path != "" {
		b.WriteString(p.Path + ": ")
	}
	return b.String() + p.Message
}

// Problems is every problem found, so a file is fixed in one pass.
type Problems []Problem

func (p Problems) Error() string {
	lines := make([]string, len(p))
	for i, x := range p {
		lines[i] = x.Error()
	}
	return strings.Join(lines, "\n")
}

// Object is one document, decoded, with defaults applied and checked by itself.
// Value is a pointer to one of the types of this package.
type Object struct {
	Kind  string
	Name  string
	Value any

	document int
	lines    map[string]int
}

// Problem reports a problem that only shows up next to other objects.
func (o Object) Problem(path, format string, args ...any) Problem {
	return Problem{Document: o.document, Object: o.Kind + "/" + o.Name, Line: lineOf(o.lines, path), Path: path, Message: fmt.Sprintf(format, args...)}
}

// lineOf finds the line of a path or of the closest parent in the file.
func lineOf(lines map[string]int, path string) int {
	for {
		if n, ok := lines[path]; ok {
			return n
		}
		cut := strings.LastIndexAny(path, ".[")
		if cut < 0 {
			return lines[""]
		}
		path = path[:cut]
	}
}

var kinds = map[string]struct {
	apiVersion string
	empty      func() any
}{
	KindConfigMap:  {"v1", func() any { return new(ConfigMap) }},
	KindClaim:      {"v1", func() any { return new(Claim) }},
	KindService:    {"v1", func() any { return new(Service) }},
	KindDeployment: {"apps/v1", func() any { return new(Deployment) }},
	KindAutoscaler: {"autoscaling/v2", func() any { return new(Autoscaler) }},
}

// Parse reads a file with any number of documents. The error is Problems when
// the YAML is well formed and its content is not acceptable.
func Parse(file []byte) ([]Object, error) {
	var objects []Object
	var problems Problems
	seen := map[string]int{}
	dec := yaml.NewDecoder(bytes.NewReader(file))
	for number := 1; ; number++ {
		var doc yaml.Node
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("document %d: %w", number, err)
		}
		root := doc.Content[0]
		if root.Tag == "!!null" {
			continue
		}
		o, found := parseDocument(number, root)
		problems = append(problems, found...)
		id := o.Kind + "/" + o.Name
		if first, dup := seen[id]; dup && o.Name != "" {
			problems = append(problems, o.Problem("metadata.name", "already declared in document %d", first))
		}
		seen[id] = number
		objects = append(objects, o)
	}
	if len(problems) > 0 {
		slices.SortStableFunc(problems, func(a, b Problem) int {
			return cmp.Or(cmp.Compare(a.Document, b.Document), cmp.Compare(a.Line, b.Line), cmp.Compare(a.Path, b.Path))
		})
		return nil, problems
	}
	return objects, nil
}

func parseDocument(number int, root *yaml.Node) (Object, Problems) {
	d := &decoder{document: number, lines: map[string]int{"": root.Line}}
	if root.Kind != yaml.MappingNode {
		d.fail("", "must be an object with apiVersion, kind, metadata and spec")
		return Object{}, d.problems
	}
	var header struct{ apiVersion, kind string }
	rest := &yaml.Node{Kind: yaml.MappingNode, Line: root.Line}
	for i := 0; i+1 < len(root.Content); i += 2 {
		key, value := root.Content[i], root.Content[i+1]
		switch key.Value {
		case "apiVersion", "kind":
			_, repeated := d.lines[key.Value]
			d.lines[key.Value] = key.Line
			if repeated {
				d.fail(key.Value, "field is repeated")
			} else if key.Value == "kind" {
				header.kind = value.Value
			} else {
				header.apiVersion = value.Value
			}
		default:
			rest.Content = append(rest.Content, key, value)
		}
	}
	kind, ok := kinds[header.kind]
	if !ok {
		d.fail("kind", "%q is not supported; use Deployment, Service, ConfigMap, PersistentVolumeClaim or HorizontalPodAutoscaler", header.kind)
		return Object{}, d.problems
	}
	d.object = header.kind
	if header.apiVersion != kind.apiVersion {
		d.fail("apiVersion", "must be %s for a %s, not %q", kind.apiVersion, header.kind, header.apiVersion)
	}
	v := kind.empty()
	d.decode(rest, reflect.ValueOf(v).Elem(), "")
	name := reflect.ValueOf(v).Elem().FieldByName("Metadata").FieldByName("Name").String()
	if name != "" {
		d.object += "/" + name
		for i := range d.problems {
			d.problems[i].Object = d.object
		}
	}
	// Checking half an object would only add noise to what is already wrong.
	if len(d.problems) == 0 {
		check(d, v)
	}
	return Object{Kind: header.kind, Name: name, Value: v, document: number, lines: d.lines}, d.problems
}

// decoder fills the structs of this package from YAML nodes. It exists because
// the errors must carry the path and the line, and because nothing may be
// ignored or converted silently.
type decoder struct {
	document int
	object   string
	lines    map[string]int
	problems Problems
}

func (d *decoder) fail(path, format string, args ...any) {
	d.problems = append(d.problems, Problem{Document: d.document, Object: d.object, Line: lineOf(d.lines, path), Path: path, Message: fmt.Sprintf(format, args...)})
}

func join(path, field string) string {
	if strings.ContainsAny(field, "./[") {
		return path + "[" + strconv.Quote(field) + "]"
	}
	if path == "" {
		return field
	}
	return path + "." + field
}

func at(path string, i int) string { return path + "[" + strconv.Itoa(i) + "]" }

var (
	quantityType    = reflect.TypeFor[Quantity]()
	intOrStringType = reflect.TypeFor[IntOrString]()
)

func (d *decoder) decode(n *yaml.Node, v reflect.Value, path string) {
	if n.Kind == yaml.AliasNode || n.Anchor != "" {
		d.fail(path, "anchors and aliases are not supported")
		return
	}
	if n.Tag == "!!null" {
		return // The API treats null as absent.
	}
	switch {
	case v.Type() == quantityType:
		if d.scalar(n, path, "a quantity", "!!int", "!!float", "!!str") {
			q, err := ParseQuantity(n.Value)
			if err != nil {
				d.fail(path, "%v", err)
				return
			}
			v.Set(reflect.ValueOf(q))
		}
	case v.Type() == intOrStringType:
		if n.Tag == "!!int" {
			var x int
			d.integer(n, path, &x)
			v.Set(reflect.ValueOf(Int(x)))
		} else if d.scalar(n, path, "a number or a string", "!!str") {
			v.Set(reflect.ValueOf(Str(n.Value)))
		}
	case v.Kind() == reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		d.decode(n, v.Elem(), path)
	case v.Kind() == reflect.Struct:
		d.structure(n, v, path)
	case v.Kind() == reflect.Map:
		d.stringMap(n, v, path)
	case v.Kind() == reflect.Slice:
		if n.Kind != yaml.SequenceNode {
			d.fail(path, "must be a list")
			return
		}
		v.Set(reflect.MakeSlice(v.Type(), len(n.Content), len(n.Content)))
		for i, item := range n.Content {
			d.lines[at(path, i)] = item.Line
			d.decode(item, v.Index(i), at(path, i))
		}
	case v.Kind() == reflect.String:
		if d.text(n, path) {
			v.SetString(n.Value)
		}
	case v.Kind() == reflect.Int:
		var x int
		if d.scalar(n, path, "a whole number", "!!int") {
			d.integer(n, path, &x)
			v.SetInt(int64(x))
		}
	default:
		panic("manifest: no decoder for " + v.Type().String())
	}
}

func (d *decoder) structure(n *yaml.Node, v reflect.Value, path string) {
	fields := map[string]reflect.Value{}
	for i := range v.NumField() {
		name, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
		fields[name] = v.Field(i)
	}
	d.each(n, path, func(key string, value *yaml.Node, at string) {
		if f, ok := fields[key]; ok {
			d.decode(value, f, at)
		} else {
			d.fail(at, "unknown or unsupported field")
		}
	})
}

func (d *decoder) stringMap(n *yaml.Node, v reflect.Value, path string) {
	m := map[string]string{}
	d.each(n, path, func(key string, value *yaml.Node, at string) {
		if d.text(value, at) {
			m[key] = value.Value
		}
	})
	v.Set(reflect.ValueOf(m))
}

func (d *decoder) each(n *yaml.Node, path string, f func(key string, value *yaml.Node, at string)) {
	if n.Kind != yaml.MappingNode {
		d.fail(path, "must be an object")
		return
	}
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i]
		at := join(path, key.Value)
		d.lines[at] = key.Line
		if seen[key.Value] {
			d.fail(at, "field is repeated")
			continue
		}
		seen[key.Value] = true
		f(key.Value, n.Content[i+1], at)
	}
}

func (d *decoder) scalar(n *yaml.Node, path, want string, tags ...string) bool {
	for _, t := range tags {
		if n.Kind == yaml.ScalarNode && n.Tag == t {
			return true
		}
	}
	d.fail(path, "must be %s", want)
	return false
}

// text refuses what Kubernetes would read as another type. Its parser follows
// YAML 1.1, where a bare yes or off is a boolean.
func (d *decoder) text(n *yaml.Node, path string) bool {
	plain := n.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle|yaml.LiteralStyle|yaml.FoldedStyle) == 0
	switch strings.ToLower(n.Value) {
	case "y", "yes", "n", "no", "on", "off":
		if plain && n.Kind == yaml.ScalarNode {
			d.fail(path, "must be a string: write %q, with quotes", n.Value)
			return false
		}
	}
	if n.Kind == yaml.ScalarNode && n.Tag != "!!str" {
		d.fail(path, "must be a string: write %q, with quotes", n.Value)
		return false
	}
	return d.scalar(n, path, "a string", "!!str")
}

// integer has the range of most numbers in the API of Kubernetes. That many
// seconds are also a valid time.Duration.
func (d *decoder) integer(n *yaml.Node, path string, x *int) {
	var v int32
	if err := n.Decode(&v); err != nil {
		d.fail(path, "%q is not a whole number in range", n.Value)
	}
	*x = int(v)
}
