package tlsconfig

import (
	"bytes"
	"crypto/tls"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestConfig_NewConfig(t *testing.T) {
	c := NewConfig()
	require.Empty(t, c.Ciphers)
	require.Zero(t, c.MinVersion)
	require.Zero(t, c.MaxVersion)
	require.Empty(t, c.Curves)

	// An unset Config is valid and parses to a nil *tls.Config so callers can
	// distinguish "nothing configured" from "configured".
	require.NoError(t, c.Validate())
	parsed, err := c.Parse()
	require.NoError(t, err)
	require.Nil(t, parsed)
	require.Empty(t, c.Warnings())
}

func TestConfig_Parse(t *testing.T) {
	tests := []struct {
		name     string
		config   Config
		expected *tls.Config
	}{
		{
			name:     "empty config parses to nil",
			config:   Config{},
			expected: nil,
		},
		{
			name:   "ciphers preserve order",
			config: Config{Ciphers: []CipherSuite{CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384), CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)}},
			expected: &tls.Config{
				CipherSuites: []uint16{tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
			},
		},
		{
			name:     "versions",
			config:   Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS13},
			expected: &tls.Config{MinVersion: tls.VersionTLS12, MaxVersion: tls.VersionTLS13},
		},
		{
			name:     "curves preserve order",
			config:   Config{Curves: []Curve{Curve(tls.X25519), Curve(tls.CurveP256)}},
			expected: &tls.Config{CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256}},
		},
		{
			name: "post-quantum only",
			config: Config{
				MinVersion: tls.VersionTLS13,
				Curves:     []Curve{Curve(tls.X25519MLKEM768), Curve(tls.SecP256r1MLKEM768), Curve(tls.SecP384r1MLKEM1024)},
			},
			expected: &tls.Config{
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024},
			},
		},
		{
			// A classic curve stays usable with TLS 1.2, so TLS 1.3 is not required.
			name:   "post-quantum hybrid with a classic fallback",
			config: Config{Curves: []Curve{Curve(tls.X25519MLKEM768), Curve(tls.X25519)}},
			expected: &tls.Config{
				CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			},
		},
		{
			name: "everything together",
			config: Config{
				Ciphers:    []CipherSuite{CipherSuite(tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384)},
				MinVersion: tls.VersionTLS12,
				MaxVersion: tls.VersionTLS13,
				Curves:     []Curve{Curve(tls.SecP384r1MLKEM1024), Curve(tls.CurveP384)},
			},
			expected: &tls.Config{
				CipherSuites:     []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384},
				MinVersion:       tls.VersionTLS12,
				MaxVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, tt.config.Validate())
			parsed, err := tt.config.Parse()
			require.NoError(t, err)
			require.Equal(t, tt.expected, parsed)
		})
	}
}

func TestConfig_ValidateReportsEveryError(t *testing.T) {
	// Each problem's message fragment appears in no other problem's message.
	type want struct {
		err      error
		contains string
	}
	tests := []struct {
		name   string
		config Config
		want   []want
	}{
		{
			name: "ciphers and versions",
			config: Config{
				Ciphers:    []CipherSuite{0xFFFF, 0xFFFE},
				MinVersion: 0x0200,
				MaxVersion: 0x9999,
			},
			want: []want{
				{ErrUnknownCipherSuite, `ciphers: unknown cipher suite: "0xFFFF". available ciphers: `},
				{ErrUnknownCipherSuite, `ciphers: unknown cipher suite: "0xFFFE". available ciphers: `},
				{ErrUnknownVersion, `min-version: unknown tls version: "0x0200". available versions: `},
				{ErrUnknownVersion, `max-version: unknown tls version: "0x9999". available versions: `},
			},
		},
		{
			name: "cipher and curve",
			config: Config{
				Ciphers: []CipherSuite{0xFFFF},
				Curves:  []Curve{0xFFFF},
			},
			want: []want{
				{ErrUnknownCipherSuite, `ciphers: unknown cipher suite: "0xFFFF". available ciphers: `},
				{ErrUnknownCurve, `curves: unknown curve: "CurveID(65535)". available curves: `},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			require.Error(t, err)
			for _, w := range tt.want {
				require.ErrorIs(t, err, w.err)
				require.ErrorContains(t, err, w.contains)
			}
		})
	}
}

func TestConfig_ValidateErrors(t *testing.T) {
	tests := []struct {
		name   string
		config Config
		err    error
		errMsg string
	}{
		{
			name:   "unknown cipher set from Go",
			config: Config{Ciphers: []CipherSuite{CipherSuite(tls.TLS_AES_128_GCM_SHA256), 0xFFFF}},
			err:    ErrUnknownCipherSuite,
			errMsg: `unknown cipher suite: "0xFFFF". available ciphers: `,
		},
		{
			name:   "unknown min version set from Go",
			config: Config{MinVersion: 0x9999},
			err:    ErrUnknownVersion,
			errMsg: `unknown tls version: "0x9999". available versions: `,
		},
		{
			name:   "unknown max version set from Go",
			config: Config{MaxVersion: 0x0200},
			err:    ErrUnknownVersion,
			errMsg: `unknown tls version: "0x0200". available versions: `,
		},
		{
			name:   "unknown curve set from Go",
			config: Config{Curves: []Curve{Curve(tls.X25519), 0xFFFF}},
			err:    ErrUnknownCurve,
			errMsg: `unknown curve: "CurveID(65535)". available curves: `,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.config.Validate()
			require.ErrorIs(t, err, tt.err)
			require.ErrorContains(t, err, tt.errMsg)

			// Parse validates first and must refuse the same config.
			parsed, err := tt.config.Parse()
			require.ErrorIs(t, err, tt.err)
			require.Nil(t, parsed)
		})
	}
}

func TestConfig_Warnings(t *testing.T) {
	tests := []struct {
		name     string
		config   Config
		expected []string
	}{
		{
			name: "secure TLS 1.2 and 1.3 config",
			config: Config{
				Ciphers:    []CipherSuite{CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)},
				MinVersion: tls.VersionTLS12,
				MaxVersion: tls.VersionTLS13,
				Curves:     []Curve{Curve(tls.X25519MLKEM768), Curve(tls.X25519)},
			},
			expected: nil,
		},
		{
			name: "post-quantum only",
			config: Config{
				MinVersion: tls.VersionTLS13,
				Curves:     []Curve{Curve(tls.X25519MLKEM768)},
			},
			expected: nil,
		},
		{
			name:   "legacy TLS 1.1",
			config: Config{MinVersion: tls.VersionTLS11},
			expected: []string{
				"min-version TLS1.1 allows TLS versions older than TLS1.2, which are insecure; use it only for legacy clients",
			},
		},
		{
			name:   "SSL 3.0 minimum",
			config: Config{MinVersion: versionSSL30},
			expected: []string{
				"min-version SSL3.0: SSLv3 is not supported, so the oldest version allowed is TLS1.0",
			},
		},
		{
			name:   "SSL 3.0 maximum",
			config: Config{MaxVersion: versionSSL30},
			expected: []string{
				"max-version SSL3.0 is older than TLS1.0, the oldest version supported; every TLS connection will fail",
			},
		},
		{
			// The empty range is reported once, not again as min above max.
			name:   "SSL 3.0 maximum with a min version",
			config: Config{MinVersion: tls.VersionTLS10, MaxVersion: versionSSL30},
			expected: []string{
				"min-version TLS1.0 allows TLS versions older than TLS1.2, which are insecure; use it only for legacy clients",
				"max-version SSL3.0 is older than TLS1.0, the oldest version supported; every TLS connection will fail",
			},
		},
		{
			name:   "min above max",
			config: Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS12},
			expected: []string{
				"min-version TLS1.3 is newer than max-version TLS1.2; every TLS connection will fail",
			},
		},
		{
			name:   "TLS 1.1 maximum with the default min version",
			config: Config{MaxVersion: tls.VersionTLS11},
			expected: []string{
				"max-version TLS1.1 is older than TLS1.2, the default min-version; every TLS connection will fail unless min-version is set to TLS1.1 or older",
			},
		},
		{
			name:   "TLS 1.0 maximum with the default min version",
			config: Config{MaxVersion: tls.VersionTLS10},
			expected: []string{
				"max-version TLS1.0 is older than TLS1.2, the default min-version; every TLS connection will fail unless min-version is set to TLS1.0 or older",
			},
		},
		{
			name:     "TLS 1.2 maximum with the default min version",
			config:   Config{MaxVersion: tls.VersionTLS12},
			expected: nil,
		},
		{
			name:   "legacy TLS 1.0 to 1.1",
			config: Config{MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11},
			expected: []string{
				"min-version TLS1.0 allows TLS versions older than TLS1.2, which are insecure; use it only for legacy clients",
			},
		},
		{
			name: "ciphers with a TLS 1.3 minimum",
			config: Config{
				Ciphers:    []CipherSuite{CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256), CipherSuite(tls.TLS_AES_128_GCM_SHA256)},
				MinVersion: tls.VersionTLS13,
			},
			expected: []string{
				"ciphers have no effect because min-version is TLS1.3, and TLS 1.3 cipher suites cannot be configured",
			},
		},
		{
			name: "TLS 1.3 suites mixed with usable ones",
			config: Config{Ciphers: []CipherSuite{
				CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256),
				CipherSuite(tls.TLS_AES_128_GCM_SHA256),
				CipherSuite(tls.TLS_CHACHA20_POLY1305_SHA256),
			}},
			expected: []string{
				"ciphers TLS_AES_128_GCM_SHA256, TLS_CHACHA20_POLY1305_SHA256 are TLS 1.3 cipher suites, which cannot be configured; they have no effect",
			},
		},
		{
			name:   "only TLS 1.3 suites",
			config: Config{Ciphers: []CipherSuite{CipherSuite(tls.TLS_AES_256_GCM_SHA384)}},
			expected: []string{
				"ciphers TLS_AES_256_GCM_SHA384 are TLS 1.3 cipher suites, which cannot be configured; they have no effect",
				"ciphers has no TLS 1.0–1.2 cipher suite, so every connection older than TLS 1.3 will fail",
			},
		},
		{
			name:   "fallback SCSV",
			config: Config{Ciphers: []CipherSuite{CipherSuite(tls.TLS_FALLBACK_SCSV), CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256)}},
			expected: []string{
				"ciphers: TLS_FALLBACK_SCSV is not a cipher suite and has no effect",
			},
		},
		{
			name:   "post-quantum only with the default min version",
			config: Config{Curves: []Curve{Curve(tls.X25519MLKEM768)}},
			expected: []string{
				`curves X25519MLKEM768 require TLS 1.3, so TLS connections older than TLS 1.3 cannot use them; set min-version = "TLS1.3" to allow only TLS 1.3, or add a curve usable before TLS 1.3`,
			},
		},
		{
			name: "post-quantum only with TLS 1.2 allowed",
			config: Config{
				MinVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.SecP256r1MLKEM768), Curve(tls.SecP384r1MLKEM1024)},
			},
			expected: []string{
				`curves SecP256r1MLKEM768, SecP384r1MLKEM1024 require TLS 1.3, so TLS connections older than TLS 1.3 cannot use them; set min-version = "TLS1.3" to allow only TLS 1.3, or add a curve usable before TLS 1.3`,
			},
		},
		{
			name:   "pure ML-KEM with the default min version",
			config: Config{Curves: []Curve{Curve(tls.MLKEM1024)}},
			expected: []string{
				`curves MLKEM1024 require TLS 1.3, so TLS connections older than TLS 1.3 cannot use them; set min-version = "TLS1.3" to allow only TLS 1.3, or add a curve usable before TLS 1.3`,
			},
		},
		{
			name: "post-quantum only with a TLS 1.2 max version",
			config: Config{
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.X25519MLKEM768)},
			},
			expected: []string{
				`curves X25519MLKEM768 require TLS 1.3, but max-version is TLS1.2, so no TLS connection can use them; remove max-version and set min-version = "TLS1.3" to use them, or add a curve usable before TLS 1.3`,
			},
		},
		{
			name: "pure ML-KEM with a TLS 1.2 max version",
			config: Config{
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.MLKEM1024)},
			},
			expected: []string{
				`curves MLKEM1024 require TLS 1.3, but max-version is TLS1.2, so no TLS connection can use them; remove max-version and set min-version = "TLS1.3" to use them, or add a curve usable before TLS 1.3`,
			},
		},
		{
			// No version is left for a classic curve, so adding one is not offered.
			name: "post-quantum only with a TLS 1.3 min version above a TLS 1.2 max version",
			config: Config{
				MinVersion: tls.VersionTLS13,
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.X25519MLKEM768)},
			},
			expected: []string{
				"min-version TLS1.3 is newer than max-version TLS1.2; every TLS connection will fail",
				`curves X25519MLKEM768 require TLS 1.3, but max-version is TLS1.2, so no TLS connection can use them; remove max-version and set min-version = "TLS1.3" to use them`,
			},
		},
		{
			// SSL3.0 is not implemented, so no version is left for a classic curve.
			name: "post-quantum only with SSL 3.0 min and max versions",
			config: Config{
				MinVersion: versionSSL30,
				MaxVersion: versionSSL30,
				Curves:     []Curve{Curve(tls.X25519MLKEM768)},
			},
			expected: []string{
				"min-version SSL3.0: SSLv3 is not supported, so the oldest version allowed is TLS1.0",
				"max-version SSL3.0 is older than TLS1.0, the oldest version supported; every TLS connection will fail",
				`curves X25519MLKEM768 require TLS 1.3, but max-version is SSL3.0, so no TLS connection can use them; remove max-version and set min-version = "TLS1.3" to use them`,
			},
		},
		{
			// No version is left for a classic curve, so adding one is not offered.
			name: "post-quantum only with a TLS 1.1 max version below the default min version",
			config: Config{
				MaxVersion: tls.VersionTLS11,
				Curves:     []Curve{Curve(tls.X25519MLKEM768)},
			},
			expected: []string{
				"max-version TLS1.1 is older than TLS1.2, the default min-version; every TLS connection will fail unless min-version is set to TLS1.1 or older",
				`curves X25519MLKEM768 require TLS 1.3, but max-version is TLS1.1, so no TLS connection can use them; remove max-version and set min-version = "TLS1.3" to use them`,
			},
		},
		{
			name: "TLS 1.3 curves mixed with usable ones and a TLS 1.2 max version",
			config: Config{
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.X25519MLKEM768), Curve(tls.X25519), Curve(tls.SecP256r1MLKEM768)},
			},
			expected: []string{
				"curves X25519MLKEM768, SecP256r1MLKEM768 require TLS 1.3, but max-version is TLS1.2; they have no effect",
			},
		},
		{
			name: "pure ML-KEM mixed with a usable curve and a TLS 1.2 max version",
			config: Config{
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.X25519), Curve(tls.MLKEM1024)},
			},
			expected: []string{
				"curves MLKEM1024 require TLS 1.3, but max-version is TLS1.2; they have no effect",
			},
		},
		{
			name: "curves usable before TLS 1.3 with a TLS 1.2 max version",
			config: Config{
				MaxVersion: tls.VersionTLS12,
				Curves:     []Curve{Curve(tls.X25519), Curve(tls.CurveP256)},
			},
			expected: nil,
		},
		{
			name: "legacy version and insecure ciphers",
			config: Config{
				Ciphers:    []CipherSuite{CipherSuite(tls.TLS_RSA_WITH_3DES_EDE_CBC_SHA), CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256), CipherSuite(tls.TLS_RSA_WITH_AES_128_CBC_SHA)},
				MinVersion: tls.VersionTLS10,
			},
			expected: []string{
				"min-version TLS1.0 allows TLS versions older than TLS1.2, which are insecure; use it only for legacy clients",
				"ciphers TLS_RSA_WITH_3DES_EDE_CBC_SHA, TLS_RSA_WITH_AES_128_CBC_SHA are insecure; use them only for legacy clients",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Warnings describe configs that are allowed, so every case must be valid.
			require.NoError(t, tt.config.Validate())
			require.Equal(t, tt.expected, tt.config.Warnings())
		})
	}
}

func TestVersion_Text(t *testing.T) {
	for _, tt := range []struct {
		text    string
		version Version
		printed string
	}{
		{"", 0, ""},
		{"tls1.0", tls.VersionTLS10, "TLS1.0"},
		{"1.1", tls.VersionTLS11, "TLS1.1"},
		{"TLS1.2", tls.VersionTLS12, "TLS1.2"},
		{"Tls1.3", tls.VersionTLS13, "TLS1.3"},
		{"ssl3.0", versionSSL30, "SSL3.0"},
	} {
		t.Run(tt.text, func(t *testing.T) {
			var v Version
			require.NoError(t, v.UnmarshalText([]byte(tt.text)))
			require.Equal(t, tt.version, v)

			text, err := v.MarshalText()
			require.NoError(t, err)
			require.Equal(t, tt.printed, string(text))
			require.Equal(t, tt.printed, v.String())
		})
	}

	// Unknown names are refused and leave the value alone.
	v := Version(tls.VersionTLS12)
	err := v.UnmarshalText([]byte("TLS 1.3"))
	require.ErrorIs(t, err, ErrUnknownVersion)
	require.ErrorContains(t, err, `unknown tls version: "TLS 1.3"`)
	require.Equal(t, Version(tls.VersionTLS12), v)

	// Unknown values print as hex instead of failing.
	text, err := Version(0x9999).MarshalText()
	require.NoError(t, err)
	require.Equal(t, "0x9999", string(text))
}

func TestCipherSuite_Text(t *testing.T) {
	for _, tt := range []struct {
		text    string
		suite   CipherSuite
		printed string
	}{
		{"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256", CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256), "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"},
		{"tls_aes_256_gcm_sha384", CipherSuite(tls.TLS_AES_256_GCM_SHA384), "TLS_AES_256_GCM_SHA384"},
		{"TLS_RSA_WITH_RC4_128_SHA", CipherSuite(tls.TLS_RSA_WITH_RC4_128_SHA), "TLS_RSA_WITH_RC4_128_SHA"},
		// The crypto/tls name and the legacy alias both work; the crypto/tls name is printed.
		{"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256", CipherSuite(tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256), "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"},
		{"TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305", CipherSuite(tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256), "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"},
		{"TLS_FALLBACK_SCSV", CipherSuite(tls.TLS_FALLBACK_SCSV), "TLS_FALLBACK_SCSV"},
	} {
		t.Run(tt.text, func(t *testing.T) {
			var cs CipherSuite
			require.NoError(t, cs.UnmarshalText([]byte(tt.text)))
			require.Equal(t, tt.suite, cs)

			text, err := cs.MarshalText()
			require.NoError(t, err)
			require.Equal(t, tt.printed, string(text))
			require.Equal(t, tt.printed, cs.String())
		})
	}

	for _, name := range []string{"", "BOGUS", "0x1301"} {
		var cs CipherSuite
		err := cs.UnmarshalText([]byte(name))
		require.ErrorIs(t, err, ErrUnknownCipherSuite)
		require.ErrorContains(t, err, fmt.Sprintf("unknown cipher suite: %q", name))
	}

	text, err := CipherSuite(0xFFFF).MarshalText()
	require.NoError(t, err)
	require.Equal(t, "0xFFFF", string(text))
}

func TestCurve_Text(t *testing.T) {
	for _, tt := range []struct {
		text    string
		curve   Curve
		printed string
	}{
		{"X25519MLKEM768", Curve(tls.X25519MLKEM768), "X25519MLKEM768"},
		{"x25519mlkem768", Curve(tls.X25519MLKEM768), "X25519MLKEM768"},
		{"SecP256r1MLKEM768", Curve(tls.SecP256r1MLKEM768), "SecP256r1MLKEM768"},
		{"SECP384R1MLKEM1024", Curve(tls.SecP384r1MLKEM1024), "SecP384r1MLKEM1024"},
		{"x25519", Curve(tls.X25519), "X25519"},
		{"CurveP256", Curve(tls.CurveP256), "CurveP256"},
		{"secp256r1", Curve(tls.CurveP256), "CurveP256"},
		{"prime256v1", Curve(tls.CurveP256), "CurveP256"},
		{"p-256", Curve(tls.CurveP256), "CurveP256"},
		{"secp384r1", Curve(tls.CurveP384), "CurveP384"},
		{"P-384", Curve(tls.CurveP384), "CurveP384"},
		{"secp521r1", Curve(tls.CurveP521), "CurveP521"},
		{"P-521", Curve(tls.CurveP521), "CurveP521"},
	} {
		t.Run(tt.text, func(t *testing.T) {
			var c Curve
			require.NoError(t, c.UnmarshalText([]byte(tt.text)))
			require.Equal(t, tt.curve, c)

			text, err := c.MarshalText()
			require.NoError(t, err)
			require.Equal(t, tt.printed, string(text))
			require.Equal(t, tt.printed, c.String())
		})
	}

	for _, name := range []string{"", "bogus", "CurveID(29)", "29"} {
		var c Curve
		err := c.UnmarshalText([]byte(name))
		require.ErrorIs(t, err, ErrUnknownCurve)
		require.ErrorContains(t, err, fmt.Sprintf("unknown curve: %q", name))
	}

	text, err := Curve(0xFFFF).MarshalText()
	require.NoError(t, err)
	require.Equal(t, "CurveID(65535)", string(text))
}

// TestVersionTable_FindsKnownVersions guards the runtime discovery in
// versionTable against changes to tls.VersionName.
func TestVersionTable_FindsKnownVersions(t *testing.T) {
	for _, v := range []Version{tls.VersionTLS10, tls.VersionTLS11, tls.VersionTLS12, tls.VersionTLS13} {
		name, ok := versionTable().name(v)
		require.True(t, ok, "version 0x%04X not discovered", uint16(v))
		require.Regexp(t, `^TLS1\.\d$`, name)
	}
	require.Equal(t, []string{"TLS1.0", "TLS1.1", "TLS1.2", "TLS1.3"}, versionTable().available)
}

// TestCipherTable_MatchesCryptoTLS checks every suite crypto/tls implements is
// accepted under its crypto/tls name.
func TestCipherTable_MatchesCryptoTLS(t *testing.T) {
	var configurable []string
	for _, cs := range slices.Concat(tls.CipherSuites(), tls.InsecureCipherSuites()) {
		got, ok := cipherTable().lookup(cs.Name)
		require.True(t, ok, "cipher suite %s not accepted", cs.Name)
		require.Equal(t, CipherSuite(cs.ID), got)
		if slices.ContainsFunc(cs.SupportedVersions, func(v uint16) bool { return v < tls.VersionTLS13 }) {
			configurable = append(configurable, cs.Name)
		}
	}
	// Errors offer only the crypto/tls names of configurable suites: not
	// legacy aliases, nor TLS 1.3 suites.
	require.ElementsMatch(t, configurable, cipherTable().available)
}

func TestCipherSuite_UsableBeforeTLS13(t *testing.T) {
	for _, tt := range []struct {
		suite    CipherSuite
		expected bool
	}{
		{CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256), true},
		{CipherSuite(tls.TLS_RSA_WITH_RC4_128_SHA), true},
		{CipherSuite(tls.TLS_AES_128_GCM_SHA256), false},
		{CipherSuite(tls.TLS_FALLBACK_SCSV), false},
		{0xFFFF, false},
	} {
		t.Run(tt.suite.String(), func(t *testing.T) {
			require.Equal(t, tt.expected, tt.suite.UsableBeforeTLS13())
		})
	}
}

func TestLists_String(t *testing.T) {
	require.Empty(t, CipherSuites(nil).String())
	require.Equal(t, "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256, 0xFFFF",
		CipherSuites{CipherSuite(tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256), 0xFFFF}.String())

	require.Empty(t, Curves(nil).String())
	require.Equal(t, "X25519MLKEM768, CurveP256",
		Curves{Curve(tls.X25519MLKEM768), Curve(tls.CurveP256)}.String())

	// Both satisfy fmt.Stringer, so %s prints the list.
	require.Equal(t, "curves X25519, MLKEM1024", fmt.Sprintf("curves %s", Curves{Curve(tls.X25519), Curve(tls.MLKEM1024)}))
}

func TestLogWarnings(t *testing.T) {
	core, logs := observer.New(zapcore.InfoLevel)
	warnings := []string{"first warning", "second warning"}
	LogWarnings(zap.New(core), warnings)

	entries := logs.AllUntimed()
	require.Len(t, entries, len(warnings))
	for i, entry := range entries {
		require.Equal(t, zapcore.WarnLevel, entry.Level)
		require.Equal(t, "TLS configuration warning", entry.Message)
		require.Equal(t, map[string]any{"section": "tls", "warning": warnings[i]}, entry.ContextMap())
	}
}

// TestCurveTable_FindsKnownCurves guards the runtime discovery in curveTable
// against changes to the format of tls.CurveID.String.
func TestCurveTable_FindsKnownCurves(t *testing.T) {
	for _, id := range []tls.CurveID{tls.CurveP256, tls.CurveP384, tls.CurveP521, tls.X25519, tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024, tls.MLKEM1024} {
		name, ok := curveTable().name(Curve(id))
		require.True(t, ok, "curve %d not discovered", id)
		require.Equal(t, id.String(), name)
	}
}

// TestCurveRequiresTLS13_CoversEveryCurve fails when a Go upgrade adds a curve,
// so someone decides whether it works before TLS 1.3.
func TestCurveRequiresTLS13_CoversEveryCurve(t *testing.T) {
	for _, name := range curveTable().available {
		c, ok := curveTable().lookup(name)
		require.True(t, ok)
		_, ok = curveRequiresTLS13[c]
		require.True(t, ok, "curve %s is missing from curveRequiresTLS13", name)
	}
}

func TestConfig_UnknownCipherListsAvailable(t *testing.T) {
	err := unknownCipher("bogus")
	require.ErrorIs(t, err, ErrUnknownCipherSuite)
	require.ErrorContains(t, err, `unknown cipher suite: "bogus"`)

	// The advice is only useful if it names ciphers the user can actually pick.
	require.ErrorContains(t, err, "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256")
	require.ErrorContains(t, err, "TLS_RSA_WITH_AES_128_CBC_SHA")

	// TLS 1.3 suites and legacy aliases are accepted but not suggested.
	require.NotContains(t, err.Error(), "TLS_AES_128_GCM_SHA256")
	require.NotContains(t, err.Error(), "TLS_AES_256_GCM_SHA384")
	require.NotContains(t, err.Error(), "TLS_CHACHA20_POLY1305_SHA256")
	require.NotContains(t, err.Error(), "TLS_FALLBACK_SCSV")
	require.NotContains(t, err.Error(), "CHACHA20_POLY1305,")
}

func TestConfig_UnknownVersionListsAvailable(t *testing.T) {
	err := unknownVersion("bogus")
	require.ErrorIs(t, err, ErrUnknownVersion)
	require.EqualError(t, err, `unknown tls version: "bogus". available versions: TLS1.0, TLS1.1, TLS1.2, TLS1.3`)
}

func TestConfig_UnknownCurveListsAvailable(t *testing.T) {
	err := unknownCurve("bogus")
	require.ErrorIs(t, err, ErrUnknownCurve)
	require.ErrorContains(t, err, `unknown curve: "bogus". available curves: `)
	require.ErrorContains(t, err, "X25519MLKEM768")
	require.ErrorContains(t, err, "CurveP256")
	require.NotContains(t, err.Error(), "secp256r1")
}

// TestConfig_DecodeErrorsHaveLines checks that a bad name is reported while
// decoding, with its line and key. The TOML decoder flattens the error to
// text, so the sentinel errors can't be matched with errors.Is here.
func TestConfig_DecodeErrorsHaveLines(t *testing.T) {
	for _, tt := range []struct {
		doc    string
		errMsg string
	}{
		{
			doc:    "[tls]\n\nciphers = [\"TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256\", \"BOGUS\"]\n",
			errMsg: `toml: line 3 (last key "tls.ciphers"): unknown cipher suite: "BOGUS". available ciphers: `,
		},
		{
			doc:    "[tls]\nmin-version = \"tls1.2\"\nmax-version = \"tls2\"\n",
			errMsg: `toml: line 3 (last key "tls.max-version"): unknown tls version: "tls2". available versions: TLS1.0, TLS1.1, TLS1.2, TLS1.3`,
		},
		{
			doc:    "[tls]\n  curves = [\"X25519MLKEM768\", \"kyber\"]\n",
			errMsg: `toml: line 2 (last key "tls.curves"): unknown curve: "kyber". available curves: `,
		},
	} {
		t.Run(tt.errMsg, func(t *testing.T) {
			section := tlsSection{TLS: NewConfig()}
			_, err := toml.Decode(tt.doc, &section)
			require.ErrorContains(t, err, tt.errMsg)
		})
	}
}

func TestConfig_CurvesFromTOMLAndEnv(t *testing.T) {
	tests := []struct {
		name     string
		doc      string
		env      map[string]string
		expected *tls.Config
	}{
		{
			name: "post-quantum only from TOML",
			doc: `
[tls]
  min-version = "tls1.3"
  curves = ["X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024"]
`,
			expected: &tls.Config{
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024},
			},
		},
		{
			name: "comma-separated curves from env",
			env: map[string]string{
				"INFLUXDB_TLS_MIN_VERSION": "1.3",
				"INFLUXDB_TLS_CURVES":      "secp384r1mlkem1024,x25519mlkem768",
			},
			expected: &tls.Config{
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024, tls.X25519MLKEM768},
			},
		},
		{
			name: "indexed curve env overrides TOML",
			doc:  "[tls]\ncurves = [\"X25519\", \"CurveP256\"]\n",
			env:  map[string]string{"INFLUXDB_TLS_CURVES_1": "X25519MLKEM768"},
			expected: &tls.Config{
				CurvePreferences: []tls.CurveID{tls.X25519, tls.X25519MLKEM768},
			},
		},
		{
			// Only TLS 1.3 connections can use these; Warnings says so.
			name: "post-quantum only without a min version",
			doc:  "[tls]\ncurves = [\"X25519MLKEM768\"]\n",
			expected: &tls.Config{
				CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := loadTLS(tt.doc, envMap(tt.env))
			require.NoError(t, err)
			require.Equal(t, tt.expected, got)
		})
	}

	// An unknown curve from env is refused.
	got, err := loadTLS("", envMap(map[string]string{"INFLUXDB_TLS_CURVES": "X25519,kyber"}))
	require.ErrorIs(t, err, ErrUnknownCurve)
	require.Nil(t, got)
}

// TestConfig_Encode checks what `influxd config` prints for the [tls] section.
func TestConfig_Encode(t *testing.T) {
	section := tlsSection{TLS: Config{
		Ciphers:    []CipherSuite{CipherSuite(tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256)},
		MinVersion: tls.VersionTLS13,
		Curves:     []Curve{Curve(tls.X25519MLKEM768)},
	}}
	var buf bytes.Buffer
	require.NoError(t, toml.NewEncoder(&buf).Encode(section))
	require.Equal(t, `[tls]
  ciphers = ["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"]
  min-version = "TLS1.3"
  max-version = ""
  curves = ["X25519MLKEM768"]
`, buf.String())

	got, err := loadTLS(buf.String(), nil)
	require.NoError(t, err)
	expected, err := section.TLS.Parse()
	require.NoError(t, err)
	require.Equal(t, expected, got)
}

// TestConfig_SampleConfigExamples requires the commented-out [tls] examples in
// etc/config.sample.toml to load together without warnings and to allow only
// post-quantum key exchange, since admins often uncomment all of them.
func TestConfig_SampleConfigExamples(t *testing.T) {
	sample, err := os.ReadFile("../../etc/config.sample.toml")
	require.NoError(t, err)

	// The [tls] section runs to the next section header or the end of the file.
	section := regexp.MustCompile(`(?ms)^\[tls\]\n(.*?)(?:^\[|\z)`).FindSubmatch(sample)
	require.NotNil(t, section, "no [tls] section in the sample config")

	names := tlsSettingNames()
	// A bare "# name =" also matches, so an example with no value fails to decode.
	example := regexp.MustCompile(`(?m)^[ \t]*# ((` + strings.Join(names, "|") + `)[ \t]*=.*)$`)
	doc := "[tls]\n"
	var found []string
	for _, m := range example.FindAllSubmatch(section[1], -1) {
		doc += string(m[1]) + "\n"
		found = append(found, string(m[2]))
	}
	// ciphers has no example: it has no effect with the examples' TLS 1.3 minimum.
	expected := slices.DeleteFunc(slices.Clone(names), func(name string) bool { return name == "ciphers" })
	require.ElementsMatch(t, expected, found, "each setting needs exactly one example:\n%s", doc)

	var s tlsSection
	md, err := toml.Decode(doc, &s)
	require.NoError(t, err, "uncommented examples:\n%s", doc)
	require.Empty(t, md.Undecoded())
	require.NoError(t, s.TLS.Validate())
	require.Empty(t, s.TLS.Warnings())

	// The examples allow only TLS 1.3 with post-quantum key exchange.
	require.Equal(t, Version(tls.VersionTLS13), s.TLS.MinVersion)
	require.NotEmpty(t, s.TLS.Curves)
	require.Subset(t, []Curve{
		Curve(tls.MLKEM1024), Curve(tls.X25519MLKEM768), Curve(tls.SecP256r1MLKEM768), Curve(tls.SecP384r1MLKEM1024),
	}, s.TLS.Curves, "the sample's curves example must list only ML-KEM curves")
}

// tlsSettingNames returns the TOML names of Config's settings.
func tlsSettingNames() []string {
	var names []string
	typ := reflect.TypeFor[Config]()
	for i := range typ.NumField() {
		names = append(names, regexp.QuoteMeta(typ.Field(i).Tag.Get("toml")))
	}
	return names
}
