package redact_test

import (
	"math"
	"testing"

	"github.com/influxdata/influxdb/pkg/redact"
	"github.com/stretchr/testify/require"
)

type Embedded struct {
	EmbeddedSecret string `toml:"embedded-secret" sensitive:"true"`
}

type Credentials struct {
	Token string `toml:"token"`
}

type Input struct {
	Name     string `toml:"name"`
	Password string `toml:"password" sensitive:"true"`
}

type credentials struct {
	Token string `toml:"token" sensitive:"true"`
}

type Section struct {
	Embedded
	credentials
	SharedSecret string       `toml:"shared-secret" sensitive:"true"`
	Creds        *Credentials `toml:"creds" sensitive:"true"`
	Skipped      string       `toml:"-" sensitive:"true"`
	Plain        string       `toml:"plain"`
}

type Config struct {
	LicenseKey string           `toml:"license-key" sensitive:"true"`
	Section    *Section         `toml:"section"`
	Inputs     []Input          `toml:"input"`
	ByName     map[string]Input `toml:"by-name"`
	Any        any              `toml:"any"`
	Ptrs       []*Input         `toml:"ptrs"`
}

func TestRedactInPlace(t *testing.T) {
	shared := &Input{Name: "p", Password: "pw"}
	cfg := Config{
		LicenseKey: "lic",
		Section: &Section{
			Embedded:     Embedded{EmbeddedSecret: "emb"},
			credentials:  credentials{Token: "tok"},
			SharedSecret: "s3cr3t",
			Creds:        &Credentials{Token: "tok"},
			Skipped:      "skip",
			Plain:        "kept",
		},
		Inputs: []Input{{Name: "a", Password: "pw"}},
		ByName: map[string]Input{"b": {Name: "b", Password: "pw"}},
		Any:    Input{Name: "c", Password: "pw"},
		Ptrs:   []*Input{shared, shared, nil},
	}
	require.NoError(t, redact.RedactInPlace(&cfg))

	require.Equal(t, Config{
		Section: &Section{Plain: "kept"},
		Inputs:  []Input{{Name: "a"}},
		ByName:  map[string]Input{"b": {Name: "b"}},
		Any:     Input{Name: "c"},
		Ptrs:    []*Input{{Name: "p"}, {Name: "p"}, nil},
	}, cfg)
}

func TestRedactInPlace_NeedsPointer(t *testing.T) {
	require.EqualError(t, redact.RedactInPlace(Config{}),
		"redact: RedactInPlace needs a non-nil pointer, got redact_test.Config")
	require.EqualError(t, redact.RedactInPlace((*Config)(nil)),
		"redact: RedactInPlace needs a non-nil pointer, got *redact_test.Config")
}

// Only "true" is accepted, so a tag cannot read as one thing and do another.
// A bad tag is reported and its field is still cleared.
func TestRedactInPlace_InvalidValue(t *testing.T) {
	type False struct {
		Secret string `sensitive:"false"`
	}
	v := False{Secret: "x"}
	require.EqualError(t, redact.RedactInPlace(&v),
		`redact: redact_test.False.Secret has tag sensitive:"false"; the only value it takes is "true"`)
	require.Empty(t, v.Secret)
}

type node struct {
	Token string `sensitive:"true"`
	Child *node
	Any   any
}

func TestRedactInPlace_Edges(t *testing.T) {
	// A value that refers to itself does not loop.
	n := &node{Token: "a"}
	n.Child = n
	n.Any = n
	require.NoError(t, redact.RedactInPlace(n))
	require.Empty(t, n.Token)

	// An embedded struct tagged sensitive is cleared whole, even unexported.
	type secretEmbed struct {
		Credentials `sensitive:"true"`
		credentials `sensitive:"true"`
	}
	e := secretEmbed{Credentials{Token: "a"}, credentials{Token: "b"}}
	require.NoError(t, redact.RedactInPlace(&e))
	require.Equal(t, secretEmbed{}, e)

	// A container type that holds itself does not hang.
	type loop []loop
	l := struct{ L loop }{L: loop{nil, loop{}}}
	require.NoError(t, redact.RedactInPlace(&l))

	// Array elements are cleared.
	type arr struct{ A [2]Input }
	a := arr{A: [2]Input{{Name: "a", Password: "x"}, {Name: "b", Password: "y"}}}
	require.NoError(t, redact.RedactInPlace(&a))
	require.Equal(t, arr{A: [2]Input{{Name: "a"}, {Name: "b"}}}, a)

	// Nil maps, interfaces, pointers and slices are left as they are.
	var empty Config
	require.NoError(t, redact.RedactInPlace(&empty))
	require.Equal(t, Config{}, empty)

	// An unexported embedded struct reached through a pointer: its exported
	// secrets are cleared, and when it is tagged sensitive all its exported
	// fields are, leaving the pointer in place.
	type ptrEmbed struct {
		*credentials
	}
	p := ptrEmbed{&credentials{Token: "a"}}
	require.NoError(t, redact.RedactInPlace(&p))
	require.Equal(t, ptrEmbed{&credentials{}}, p)
	type secretPtrEmbed struct {
		*credentials `sensitive:"true"`
	}
	sp := secretPtrEmbed{&credentials{Token: "b"}}
	require.NoError(t, redact.RedactInPlace(&sp))
	require.Equal(t, secretPtrEmbed{&credentials{}}, sp)
	var nilEmbed secretPtrEmbed
	require.NoError(t, redact.RedactInPlace(&nilEmbed))
	require.Nil(t, nilEmbed.credentials)

	// A map or slice that holds itself does not loop.
	m := map[string]any{"in": Input{Name: "a", Password: "x"}}
	m["self"] = m
	require.NoError(t, redact.RedactInPlace(&m))
	require.Equal(t, Input{Name: "a"}, m["in"])
	s := make([]any, 2)
	s[0] = s
	s[1] = Input{Name: "b", Password: "y"}
	require.NoError(t, redact.RedactInPlace(&s))
	require.Equal(t, Input{Name: "b"}, s[1])

	// A NaN key cannot be stored under again; its entry is still redacted,
	// not duplicated.
	nan := map[float64]Input{math.NaN(): {Name: "n", Password: "x"}, 1: {Name: "o", Password: "y"}}
	require.NoError(t, redact.RedactInPlace(&nan))
	require.Len(t, nan, 2)
	for k, v := range nan {
		require.Empty(t, v.Password, "key %v", k)
	}

	// Clearing a sensitive unexported embedded pointer that points back to
	// itself does not loop.
	type loopEmbed struct {
		*loopEmbed
		Token string
	}
	le := &loopEmbed{Token: "a"}
	le.loopEmbed = le
	w := struct {
		*loopEmbed `sensitive:"true"`
	}{le}
	require.NoError(t, redact.RedactInPlace(&w))
	require.Empty(t, le.Token)
}

func TestVerifyRedactTags(t *testing.T) {
	require.NoError(t, redact.VerifyRedactTags(Config{}))
	require.NoError(t, redact.VerifyRedactTags(nil))

	type Empty struct {
		Secret string `sensitive:""`
	}
	require.EqualError(t, redact.VerifyRedactTags(Empty{}),
		`redact: redact_test.Empty.Secret has tag sensitive:""; the only value it takes is "true"`)

	// Tags are checked under a secret section, a map, and a nil pointer.
	type nested struct {
		In struct {
			X string `sensitive:"false"`
		} `sensitive:"true"`
		M map[string]struct {
			Y string `sensitive:"yes"`
		}
		P *struct {
			Z string `sensitive:"no"`
		}
	}
	err := redact.VerifyRedactTags(nested{})
	require.ErrorContains(t, err, `sensitive:"false"`)
	require.ErrorContains(t, err, `sensitive:"yes"`)
	require.ErrorContains(t, err, `sensitive:"no"`)
}
