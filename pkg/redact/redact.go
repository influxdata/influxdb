// Package redact finds struct fields that hold secrets, so code that prints,
// logs or serves a struct can leave them out.
//
// Tag a field sensitive to mark it secret:
//
//	SharedSecret string `toml:"shared-secret" sensitive:"true"`
//
// "true" is the only value the tag takes; anything else panics, so a value
// such as "false" cannot read as one thing and do another. Tagging a struct
// field marks everything under it.
//
// The package only finds the marked fields; leaving them out is up to the
// caller, which knows its output format. [Paths] lists them as dotted paths in
// the naming of a given encoding, and [Set.Prune] removes them from a value
// decoded into generic maps:
//
//	var m map[string]any
//	// ... encode cfg and decode it into m, as JSON or TOML ...
//	redact.Paths(cfg, "json").Prune(m)
package redact

import (
	"fmt"
	"reflect"
	"strings"
)

// Tag is the struct tag key that marks a field secret, as Tag:"true".
const Tag = "sensitive"

// Set holds the dotted paths of secret fields, such as "http.shared-secret".
type Set map[string]struct{}

// Paths returns the dotted path of every field marked secret in the type of
// v, a struct or a pointer to one. Each path segment is the field's name in
// the struct tag nameTag, such as "toml" or "json", or its Go name when the tag
// gives none. Fields tagged "-" are skipped. An embedded struct with no name
// adds its fields to its parent's level, as encoders flatten it, and a slice of
// structs uses one path for all its elements.
func Paths(v any, nameTag string) Set {
	s := make(Set)
	s.collect(reflect.TypeOf(v), "", nameTag, make(map[reflect.Type]bool))
	return s
}

// Has reports whether path, or a path enclosing it, is secret.
func (s Set) Has(path string) bool {
	for {
		if _, ok := s[path]; ok {
			return true
		}
		i := strings.LastIndexByte(path, '.')
		if i < 0 {
			return false
		}
		path = path[:i]
	}
}

// Prune deletes the secret paths from m, a struct encoded and decoded back
// into generic values: maps of string to any, with slices of maps (or of
// values holding maps) for repeated sections.
func (s Set) Prune(m map[string]any) {
	s.prune(m, "")
}

func (s Set) prune(v any, prefix string) {
	switch v := v.(type) {
	case map[string]any:
		for k, e := range v {
			path := join(prefix, k)
			if _, ok := s[path]; ok {
				delete(v, k)
				continue
			}
			s.prune(e, path)
		}
	case []map[string]any:
		for _, e := range v {
			s.prune(e, prefix)
		}
	case []any:
		for _, e := range v {
			s.prune(e, prefix)
		}
	}
}

// collect adds the secret paths under t, at prefix, to s. active holds the
// types being walked, so a self-referencing type does not recurse forever.
func (s Set) collect(t reflect.Type, prefix, nameTag string, active map[reflect.Type]bool) {
	t = structType(t)
	if t == nil || active[t] {
		return
	}
	active[t] = true
	defer delete(active, t)

	for i := range t.NumField() {
		f := t.Field(i)
		if !f.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get(nameTag), ",")
		if name == "-" {
			continue
		}
		if name == "" {
			if f.Anonymous {
				// An untagged embedded struct: its fields sit at this level.
				s.collect(f.Type, prefix, nameTag, active)
				continue
			}
			name = f.Name
		}

		path := join(prefix, name)
		if v, ok := f.Tag.Lookup(Tag); ok {
			if v != "true" {
				panic(fmt.Sprintf(`redact: %v.%s has tag %s:%q; the only value it takes is "true"`, t, f.Name, Tag, v))
			}
			s[path] = struct{}{}
			continue
		}
		s.collect(f.Type, path, nameTag, active)
	}
}

// structType returns the struct type t holds, through pointers, slices and
// arrays, or nil if it holds none.
func structType(t reflect.Type) reflect.Type {
	for t != nil && (t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Array) {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return nil
	}
	return t
}

func join(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}
