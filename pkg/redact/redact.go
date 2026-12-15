// Package redact finds struct fields that hold secrets, so code that prints,
// logs or serves a struct can leave them out.
//
// Tag a field sensitive to mark it secret:
//
//	SharedSecret string `toml:"shared-secret" sensitive:"true"`
//
// "true" is the only value the tag takes; anything else is an error, so a
// value such as "false" cannot read as one thing and do another. Tagging a
// struct field marks everything under it.
//
// The package only finds the marked fields; leaving them out is up to the
// caller, which knows its output format. [Paths] lists them as dotted paths in
// the naming of a given encoding, and [Set.Prune] removes them from a value
// decoded into generic maps:
//
//	var m map[string]any
//	// ... encode cfg and decode it into m, as JSON or TOML ...
//	paths, err := redact.Paths(cfg, "json")
//	if err != nil { ... }
//	paths.Prune(m)
package redact

import (
	"errors"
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
//
// A field whose tag holds a value other than "true" is still marked secret,
// so a bad tag never leaks a value, and is reported in the returned error, as
// is a type that contains itself, whose paths cannot be listed.
func Paths(v any, nameTag string) (Set, error) {
	s := make(Set)
	err := s.collect(reflect.TypeOf(v), "", nameTag, false, make(map[reflect.Type]bool))
	return s, err
}

// VerifyRedactTags reports every field in the type of v whose Tag holds a
// value other than "true". It checks fields under any name, including ones an
// encoder would skip, so call it from a test of each config root.
func VerifyRedactTags(v any) error {
	_, err := Paths(v, "")
	return err
}

// Has reports whether path, or a path enclosing it, is secret.
func (s Set) Has(path string) bool {
	const PATH_SEP string = "."
	for {
		if _, ok := s[path]; ok {
			return true
		}

		cutString, _, isPath := strings.CutLast(path, PATH_SEP)
		if !isPath {
			return false
		}
		path = cutString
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

// collect adds the secret paths under t, at prefix, to s, and returns an error
// for each invalid tag. secret marks every field of t secret, for an embedded
// struct tagged sensitive. active holds the types being walked, to reject a
// type that contains itself.
func (s Set) collect(t reflect.Type, prefix, nameTag string, secret bool, active map[reflect.Type]bool) error {
	t = structType(t)
	if t == nil {
		return nil
	}
	if active[t] {
		return fmt.Errorf("redact: %v at %q contains itself", t, prefix)
	}
	active[t] = true
	defer delete(active, t)

	var errs []error
	for i := range t.NumField() {
		f := t.Field(i)
		ft := f.Type
		if ft.Kind() == reflect.Pointer {
			ft = ft.Elem()
		}
		// Encoders keep the exported fields of an unexported embedded struct.
		embedded := f.Anonymous && ft.Kind() == reflect.Struct
		if !f.IsExported() && !embedded {
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get(nameTag), ",")
		if name == "-" {
			continue
		}
		fieldSecret := secret
		if v, ok := f.Tag.Lookup(Tag); ok {
			if v != "true" {
				errs = append(errs, fmt.Errorf(`redact: %v.%s has tag %s:%q; the only value it takes is "true"`, t, f.Name, Tag, v))
			}
			fieldSecret = true
		}
		if name == "" && embedded {
			// An untagged embedded struct: its fields sit at this level.
			errs = append(errs, s.collect(ft, prefix, nameTag, fieldSecret, active))
			continue
		}
		if name == "" {
			name = f.Name
		}
		path := join(prefix, name)
		sub := s
		if fieldSecret {
			// The whole field is secret; walk it only to check its tags.
			s[path] = struct{}{}
			sub = make(Set)
		}
		errs = append(errs, sub.collect(f.Type, path, nameTag, false, active))
	}
	return errors.Join(errs...)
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
