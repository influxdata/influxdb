package redact_test

import (
	"encoding/json"
	"testing"

	"github.com/influxdata/influxdb/pkg/redact"
	"github.com/stretchr/testify/require"
)

type Embedded struct {
	EmbeddedSecret string `toml:"embedded-secret" json:"embeddedSecret" sensitive:"true"`
}

type Credentials struct {
	Token string `toml:"token" json:"token"`
}

type Input struct {
	Name     string `toml:"name" json:"name"`
	Password string `toml:"password" json:"password" sensitive:"true"`
}

type Section struct {
	Embedded
	SharedSecret string       `toml:"shared-secret" json:"sharedSecret" sensitive:"true"`
	Creds        *Credentials `toml:"creds" json:"creds" sensitive:"true"`
	Skipped      string       `toml:"-" json:"-" sensitive:"true"`
	Untagged     string       `sensitive:"true"`
	Plain        string       `toml:"plain" json:"plain"`
}

type Config struct {
	LicenseKey string   `toml:"license-key" json:"licenseKey" sensitive:"true"`
	Section    *Section `toml:"section" json:"section"`
	Inputs     []Input  `toml:"input" json:"inputs"`
}

func TestPaths(t *testing.T) {
	exp := redact.Set{
		"license-key":             {},
		"section.embedded-secret": {},
		"section.shared-secret":   {},
		"section.creds":           {},
		"section.Untagged":        {},
		"input.password":          {},
	}
	require.Equal(t, exp, paths(t, Config{}, "toml"))
	// A pointer gives the same paths as the value.
	require.Equal(t, exp, paths(t, &Config{}, "toml"))

	// The naming follows the tag key asked for.
	require.Equal(t, redact.Set{
		"licenseKey":             {},
		"section.embeddedSecret": {},
		"section.sharedSecret":   {},
		"section.creds":          {},
		"section.Untagged":       {},
		"inputs.password":        {},
	}, paths(t, Config{}, "json"))
}

func TestSet_Has(t *testing.T) {
	s := paths(t, Config{}, "toml")
	require.True(t, s.Has("license-key"))
	// Everything under a secret section is secret.
	require.True(t, s.Has("section.creds.token"))
	require.False(t, s.Has("section.plain"))
	require.False(t, s.Has("section"))
}

func TestSet_Prune(t *testing.T) {
	cfg := Config{
		LicenseKey: "lic",
		Section: &Section{
			Embedded:     Embedded{EmbeddedSecret: "emb"},
			SharedSecret: "s3cr3t",
			Creds:        &Credentials{Token: "tok"},
			Untagged:     "u",
			Plain:        "kept",
		},
		Inputs: []Input{{Name: "a", Password: "pw"}},
	}
	b, err := json.Marshal(cfg)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))

	paths(t, cfg, "json").Prune(m)

	require.Equal(t, map[string]any{
		"section": map[string]any{"plain": "kept"},
		"inputs":  []any{map[string]any{"name": "a"}},
	}, m)
}

// Only "true" is accepted, so a tag cannot read as one thing and do another.
// A bad tag is reported and its field is still marked secret.
func TestPaths_InvalidValue(t *testing.T) {
	type False struct {
		Secret string `toml:"secret" sensitive:"false"`
	}
	type Empty struct {
		Secret string `toml:"secret" sensitive:""`
	}
	s, err := redact.Paths(False{}, "toml")
	require.EqualError(t, err,
		`redact: redact_test.False.Secret has tag sensitive:"false"; the only value it takes is "true"`)
	require.Equal(t, redact.Set{"secret": {}}, s)
	require.EqualError(t, redact.VerifyRedactTags(Empty{}),
		`redact: redact_test.Empty.Secret has tag sensitive:""; the only value it takes is "true"`)
}

type node struct {
	Token string `sensitive:"true"`
	Child *node
}

type credentials struct {
	Token string `json:"token" sensitive:"true"`
}

type unexportedEmbed struct {
	credentials
}

type secretEmbed struct {
	Credentials `sensitive:"true"`
}

type secretSection struct {
	In struct {
		X string `json:"x" sensitive:"false"`
	} `json:"in" sensitive:"true"`
}

func TestPaths_Edges(t *testing.T) {
	_, err := redact.Paths(node{}, "json")
	require.EqualError(t, err, `redact: redact_test.node at "Child" contains itself`)
	require.Equal(t, redact.Set{"token": {}}, paths(t, unexportedEmbed{}, "json"))
	require.Equal(t, redact.Set{"token": {}}, paths(t, secretEmbed{}, "json"))
	require.ErrorContains(t, redact.VerifyRedactTags(secretSection{}), `sensitive:"false"`)

	// A container that holds itself holds no fields, and must not hang.
	type loop []loop
	require.Empty(t, paths(t, struct{ L loop }{}, "json"))

	// json:"-," names a field "-" rather than omitting it, and a name
	// encoding/json rejects gives way to the Go name.
	type dash struct {
		//lint:ignore SA5008 the literal name "-" is under test
		S string `json:"-," sensitive:"true"`
		Q string `json:"'q'" sensitive:"true"`
	}
	b, err := json.Marshal(dash{S: "x", Q: "y"})
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	paths(t, dash{}, "json").Prune(m)
	require.Empty(t, m)

	// A field that is secret as a whole may contain itself.
	type secretNode struct {
		Token string      `json:"token" sensitive:"true"`
		Child *secretNode `json:"child" sensitive:"true"`
	}
	require.Equal(t, redact.Set{"token": {}, "child": {}}, paths(t, secretNode{}, "json"))

	// A path cannot name map keys: a secret under a map is an error, and a
	// map field tagged sensitive is not.
	type inMap struct {
		M map[string]credentials `json:"m"`
	}
	_, err = redact.Paths(inMap{}, "json")
	require.ErrorContains(t, err, "holds secrets under a map")
	type secretMap struct {
		M map[string]credentials `json:"m" sensitive:"true"`
	}
	require.Equal(t, redact.Set{"m": {}}, paths(t, secretMap{}, "json"))

	// Tags under a map are checked.
	type badInMap struct {
		M map[string]struct {
			X string `sensitive:"yes"`
		} `sensitive:"true"`
	}
	require.ErrorContains(t, redact.VerifyRedactTags(badInMap{}), `sensitive:"yes"`)
}

func paths(t *testing.T, v any, nameTag string) redact.Set {
	t.Helper()
	s, err := redact.Paths(v, nameTag)
	require.NoError(t, err)
	return s
}
