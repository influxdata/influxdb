// Package redact clears struct fields that hold secrets, so code that prints,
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
// [RedactInPlace] sets the marked fields to their zero values, keeping the
// struct and its tags for whatever encodes it next:
//
//	if err := redact.RedactInPlace(&cfg); err != nil { ... }
//	fmt.Printf("%+v\n", cfg)
package redact

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
)

// Tag is the struct tag key that marks a field secret, as Tag:"true".
const Tag = "sensitive"

// RedactInPlace sets every field marked secret in the value v points to to
// its zero value. It follows pointers, slices, arrays, map values, interfaces
// and embedded structs, including unexported embedded structs, whose exported
// fields encoders keep; other unexported fields are left alone.
//
// Values reached through pointers, maps and slices are changed where they
// live, so pass a copy that shares none of them with a value still in use.
//
// A field whose tag holds a value other than "true" is still cleared, so a bad
// tag never leaks a value, and is reported in the returned error.
func RedactInPlace(v any) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("redact: RedactInPlace needs a non-nil pointer, got %T", v)
	}
	r := redactor{seen: make(map[ref]bool), cleared: make(map[ref]bool)}
	r.walk(rv)
	return errors.Join(r.errs...)
}

// VerifyRedactTags reports every field in the type of v whose Tag holds a
// value other than "true". It checks the type rather than a value, so it finds
// tags under nil pointers and empty maps too; call it from a test of each
// config root.
func VerifyRedactTags(v any) error {
	var errs []error
	verify(reflect.TypeOf(v), make(map[reflect.Type]bool), &errs)
	return errors.Join(errs...)
}

func verify(t reflect.Type, seen map[reflect.Type]bool, errs *[]error) {
	if t == nil || seen[t] {
		return
	}
	seen[t] = true
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		verify(t.Elem(), seen, errs)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if !visible(f) {
				continue
			}
			if v, ok := f.Tag.Lookup(Tag); ok && v != "true" {
				*errs = append(*errs, badTag(t, f, v))
			}
			verify(f.Type, seen, errs)
		}
	}
}

// ref identifies a pointer, map or slice already walked, so a value that
// refers to itself does not loop. Slices sharing a backing array differ by
// length, so n holds a slice's length.
type ref struct {
	addr uintptr
	n    int
	typ  reflect.Type
}

type redactor struct {
	seen    map[ref]bool // walked by walk
	cleared map[ref]bool // cleared by zero
	errs    []error
}

// visit reports whether v, a pointer, map or slice, was already in seen, and
// adds it.
func visit(seen map[ref]bool, v reflect.Value) bool {
	k := ref{addr: v.Pointer(), typ: v.Type()}
	if v.Kind() == reflect.Slice {
		k.n = v.Len()
	}
	if seen[k] {
		return true
	}
	seen[k] = true
	return false
}

// walk clears the secret fields under v, which must be settable where it
// holds any.
func (r *redactor) walk(v reflect.Value) {
	if !holds(v.Type()) {
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() || visit(r.seen, v) {
			return
		}
		r.walk(v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		e := v.Elem()
		switch e.Kind() {
		case reflect.Pointer, reflect.Map, reflect.Slice:
			// What these refer to can be changed through a copy of them.
			r.walk(e)
			return
		}
		if !v.CanSet() || !holds(e.Type()) {
			return
		}
		// An interface's value cannot be changed in place; change a copy.
		c := reflect.New(e.Type()).Elem()
		c.Set(e)
		r.walk(c)
		v.Set(c)
	case reflect.Struct:
		t := v.Type()
		for i := range t.NumField() {
			f := t.Field(i)
			if !visible(f) {
				continue
			}
			if tv, ok := f.Tag.Lookup(Tag); ok {
				if tv != "true" {
					r.errs = append(r.errs, badTag(t, f, tv))
				}
				r.zero(v.Field(i))
				continue
			}
			r.walk(v.Field(i))
		}
	case reflect.Slice:
		if v.Len() == 0 || visit(r.seen, v) {
			return
		}
		for i := range v.Len() {
			r.walk(v.Index(i))
		}
	case reflect.Array:
		for i := range v.Len() {
			r.walk(v.Index(i))
		}
	case reflect.Map:
		if v.IsNil() || visit(r.seen, v) {
			return
		}
		r.walkMap(v)
	}
}

// walkMap clears the secret fields under the values of m. A map value cannot
// be changed in place, so each is copied, cleared and stored back.
func (r *redactor) walkMap(m reflect.Value) {
	if reflexive(m) {
		c := reflect.New(m.Type().Elem()).Elem()
		for it := m.MapRange(); it.Next(); {
			c.Set(it.Value())
			r.walk(c)
			m.SetMapIndex(it.Key(), c)
		}
		return
	}
	// Storing under a key not equal to itself, such as NaN, adds an entry
	// rather than replacing one, so empty the map and store every entry anew.
	keys := make([]reflect.Value, 0, m.Len())
	vals := make([]reflect.Value, 0, m.Len())
	for it := m.MapRange(); it.Next(); {
		c := reflect.New(m.Type().Elem()).Elem()
		c.Set(it.Value())
		r.walk(c)
		keys = append(keys, it.Key())
		vals = append(vals, c)
	}
	m.Clear()
	for i, k := range keys {
		m.SetMapIndex(k, vals[i])
	}
}

// reflexive reports whether every key of m is equal to itself.
func reflexive(m reflect.Value) bool {
	if !mayBeIrreflexive(m.Type().Key()) {
		return true
	}
	for it := m.MapRange(); it.Next(); {
		if k := it.Key(); !k.Equal(k) {
			return false
		}
	}
	return true
}

// mayBeIrreflexive reports whether a value of type t can be unequal to
// itself: whether it can hold a floating-point NaN.
func mayBeIrreflexive(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.Interface:
		return true
	case reflect.Array:
		return mayBeIrreflexive(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if mayBeIrreflexive(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

// zero sets v to its zero value. An unexported embedded struct cannot be
// set as a whole, so its visible fields are cleared one by one.
func (r *redactor) zero(v reflect.Value) {
	if v.CanSet() {
		v.SetZero()
		return
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() || visit(r.cleared, v) {
			return
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return
	}
	t := v.Type()
	for i := range t.NumField() {
		if visible(t.Field(i)) {
			r.zero(v.Field(i))
		}
	}
}

// visible reports whether encoders see f: an exported field, or an embedded
// one whose exported fields they promote.
func visible(f reflect.StructField) bool {
	if f.IsExported() {
		return true
	}
	t := f.Type
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return f.Anonymous && t.Kind() == reflect.Struct
}

func badTag(t reflect.Type, f reflect.StructField, v string) error {
	return fmt.Errorf(`redact: %v.%s has tag %s:%q; the only value it takes is "true"`, t, f.Name, Tag, v)
}

// holdsCache maps a reflect.Type to the result of holds for it.
var holdsCache sync.Map

// holds reports whether a value of type t can hold a field marked secret,
// directly or through an interface, so walk skips everything else.
func holds(t reflect.Type) bool {
	if h, ok := holdsCache.Load(t); ok {
		return h.(bool)
	}
	h := holdsType(t, make(map[reflect.Type]bool))
	holdsCache.Store(t, h)
	return h
}

// holdsType is holds without the cache. active holds the types being walked;
// a type that contains itself holds a secret only through its other parts.
func holdsType(t reflect.Type, active map[reflect.Type]bool) bool {
	if active[t] {
		return false
	}
	active[t] = true
	defer delete(active, t)
	switch t.Kind() {
	case reflect.Interface:
		return true
	case reflect.Pointer, reflect.Slice, reflect.Array, reflect.Map:
		return holdsType(t.Elem(), active)
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			if !visible(f) {
				continue
			}
			if _, ok := f.Tag.Lookup(Tag); ok || holdsType(f.Type, active) {
				return true
			}
		}
	}
	return false
}
