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
	"unicode"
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
// are a type that contains itself and a secret under a map, whose paths cannot
// be listed; tag the field holding either sensitive instead.
func Paths(v any, nameTag string) (Set, error) {
	s := make(Set)
	err := s.collect(reflect.TypeOf(v), "", nameTag, false, make(map[reflect.Type]bool))
	return s, err
}

// VerifyRedactTags reports every field in the type of v whose Tag holds a
// value other than "true", every type that contains itself, and every secret
// under a map. It checks fields under any name, including ones an encoder
// would skip, so call it from a test of each config root.
func VerifyRedactTags(v any) error {
	_, err := Paths(v, "")
	return err
}

// Has reports whether path, or a path enclosing it, is secret.
func (s Set) Has(path string) bool {
	for {
		if _, ok := s[path]; ok {
			return true
		}

		cutString, _, isPath := strings.CutLast(path, ".")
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
// for each invalid tag. A nil s only checks tags, under a field already
// secret. secret marks every field of t secret, for an embedded struct tagged
// sensitive. active holds the types being walked, to reject a type that
// contains itself.
func (s Set) collect(t reflect.Type, prefix, nameTag string, secret bool, active map[reflect.Type]bool) error {
	t, inMap := structType(t)
	if t == nil || (s == nil && active[t]) {
		// A type already being walked has its tags checked there.
		return nil
	}
	if active[t] {
		return fmt.Errorf("redact: %v at %q contains itself", t, prefix)
	}
	if inMap && s != nil {
		// A path cannot name map keys, so a map must hold no secret.
		m := make(Set)
		err := m.collect(t, prefix, nameTag, secret, active)
		if len(m) > 0 {
			err = errors.Join(err, fmt.Errorf("redact: %v at %q holds secrets under a map; tag the map field %s instead", t, prefix, Tag))
		}
		return err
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
		// Only a bare "-" omits a field; "-," names it "-".
		tag := f.Tag.Get(nameTag)
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if nameTag == "json" && !validJSONName(name) {
			name = "" // encoding/json falls back to the Go name.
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
			if s != nil {
				s[path] = struct{}{}
			}
			sub = nil
		}
		errs = append(errs, sub.collect(f.Type, path, nameTag, false, active))
	}
	return errors.Join(errs...)
}

// structType returns the struct type t holds, through pointers, slices,
// arrays and map values, or nil if it holds none, as a container that holds
// itself does not. inMap reports whether the way to it passes a map.
func structType(t reflect.Type) (_ reflect.Type, inMap bool) {
	seen := map[reflect.Type]bool{}
	for t != nil && !seen[t] {
		switch t.Kind() {
		case reflect.Map:
			inMap = true
		case reflect.Pointer, reflect.Slice, reflect.Array:
		default:
			if t.Kind() != reflect.Struct {
				return nil, false
			}
			return t, inMap
		}
		seen[t] = true
		t = t.Elem()
	}
	return nil, false
}

func join(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

// validJSONName reports whether encoding/json accepts name from a tag, as its
// isValidTag does: letters, digits and punctuation other than quotes and
// backslash.
func validJSONName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range name {
		if !strings.ContainsRune("!#$%&()*+-./:;<=>?@[]^_{|}~ ", c) && !unicode.IsLetter(c) && !unicode.IsDigit(c) {
			return false
		}
	}
	return true
}
