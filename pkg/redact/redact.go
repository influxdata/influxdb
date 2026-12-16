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
	r := redactor{seen: make(map[pointer]bool)}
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

// pointer identifies a pointer already walked, so a value that refers to
// itself does not loop.
type pointer struct {
	addr uintptr
	typ  reflect.Type
}

type redactor struct {
	seen map[pointer]bool
	errs []error
}

// walk clears the secret fields under v, which must be settable where it
// holds any.
func (r *redactor) walk(v reflect.Value) {
	if !holds(v.Type()) {
		return
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		p := pointer{v.Pointer(), v.Type()}
		if r.seen[p] {
			return
		}
		r.seen[p] = true
		r.walk(v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		e := v.Elem()
		if e.Kind() == reflect.Pointer {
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
				zero(v.Field(i))
				continue
			}
			r.walk(v.Field(i))
		}
	case reflect.Slice, reflect.Array:
		for i := range v.Len() {
			r.walk(v.Index(i))
		}
	case reflect.Map:
		if v.IsNil() {
			return
		}
		// A map value cannot be changed in place; change a copy.
		c := reflect.New(v.Type().Elem()).Elem()
		for it := v.MapRange(); it.Next(); {
			c.Set(it.Value())
			r.walk(c)
			v.SetMapIndex(it.Key(), c)
		}
	}
}

// zero sets v to its zero value. An unexported embedded struct cannot be
// set as a whole, so its visible fields are cleared one by one.
func zero(v reflect.Value) {
	if v.CanSet() {
		v.SetZero()
		return
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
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
			zero(v.Field(i))
		}
	}
}

// visible reports whether encoders see f: an exported field, or an embedded
// one whose exported fields they promote.
func visible(f reflect.StructField) bool {
	return f.IsExported() || f.Anonymous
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
