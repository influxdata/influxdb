package tsdb

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/influxdata/influxdb/logger"
	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxql"
	"github.com/stretchr/testify/require"
)

func TestShard_ErrorPrinting(t *testing.T) {

	tests := []struct {
		nSeq int
		raw  string
	}{
		{1, string([]byte{'b', 'e', 'n', 't', 'e', 's', 't', '\t', '\n'})},
		{1, string([]byte{'b', 'e', 'n', 't', 'e', 's', 0, 0, 0xFE, 0, 0xFE, 't'})},
		{2, string([]byte{0, 0, 0, 0, 0xFE, '\t', '\n', '\t', 'b', 'e', 'n', 't', 'e', 's', 't', 0, 0, 0, 0, 0xFE, '\t', '\n', '\t', '\t', '\t'})},
	}

	for i, _ := range tests {
		f := makePrintable(tests[i].raw)
		require.True(t, models.ValidKeyToken(f))
		c := 0
		nSeq := 0
		for _, r := range f {
			if r == unPrintReplRune {
				c++
				if c == 1 {
					nSeq++
				}
				require.LessOrEqual(t, c, unPrintMaxReplRune, "too many repeated %c", unPrintReplRune)
			} else {
				c = 0
			}
		}
		require.Equalf(t, tests[i].nSeq, nSeq, "wrong number of elided sequences of replacement characters")
	}
}

func TestShard_MapType(t *testing.T) {
	var sh *TempShard

	setup := func(index string) {
		sh = NewTempShard(index)

		if err := sh.Open(); err != nil {
			t.Fatal(err)
		}

		sh.MustWritePointsString(`
cpu,host=serverA,region=uswest value=100 0
cpu,host=serverA,region=uswest value=50,val2=5  10
cpu,host=serverB,region=uswest value=25  0
mem,host=serverA value=25i 0
mem,host=serverB value=50i,val3=t 10
_reserved,region=uswest value="foo" 0
`)
	}

	for _, index := range RegisteredIndexes() {
		setup(index)
		for _, tt := range []struct {
			measurement string
			field       string
			typ         influxql.DataType
		}{
			{
				measurement: "cpu",
				field:       "value",
				typ:         influxql.Float,
			},
			{
				measurement: "cpu",
				field:       "host",
				typ:         influxql.Tag,
			},
			{
				measurement: "cpu",
				field:       "region",
				typ:         influxql.Tag,
			},
			{
				measurement: "cpu",
				field:       "val2",
				typ:         influxql.Float,
			},
			{
				measurement: "cpu",
				field:       "unknown",
				typ:         influxql.Unknown,
			},
			{
				measurement: "mem",
				field:       "value",
				typ:         influxql.Integer,
			},
			{
				measurement: "mem",
				field:       "val3",
				typ:         influxql.Boolean,
			},
			{
				measurement: "mem",
				field:       "host",
				typ:         influxql.Tag,
			},
			{
				measurement: "unknown",
				field:       "unknown",
				typ:         influxql.Unknown,
			},
			{
				measurement: "_fieldKeys",
				field:       "fieldKey",
				typ:         influxql.String,
			},
			{
				measurement: "_fieldKeys",
				field:       "fieldType",
				typ:         influxql.String,
			},
			{
				measurement: "_fieldKeys",
				field:       "unknown",
				typ:         influxql.Unknown,
			},
			{
				measurement: "_series",
				field:       "key",
				typ:         influxql.String,
			},
			{
				measurement: "_series",
				field:       "unknown",
				typ:         influxql.Unknown,
			},
			{
				measurement: "_tagKeys",
				field:       "tagKey",
				typ:         influxql.String,
			},
			{
				measurement: "_tagKeys",
				field:       "unknown",
				typ:         influxql.Unknown,
			},
			{
				measurement: "_reserved",
				field:       "value",
				typ:         influxql.String,
			},
			{
				measurement: "_reserved",
				field:       "region",
				typ:         influxql.Tag,
			},
		} {
			name := fmt.Sprintf("%s_%s_%s", index, tt.measurement, tt.field)
			t.Run(name, func(t *testing.T) {
				typ, err := sh.mapType(tt.measurement, tt.field)
				if err != nil {
					t.Fatal(err)
				}

				if have, want := typ, tt.typ; have != want {
					t.Errorf("unexpected data type: have=%#v want=%#v", have, want)
				}
			})
		}
		sh.Close()
	}
}

func TestShard_MeasurementsByRegex(t *testing.T) {
	var sh *TempShard
	setup := func(index string) {
		sh = NewTempShard(index)
		if err := sh.Open(); err != nil {
			t.Fatal(err)
		}

		sh.MustWritePointsString(`
cpu,host=serverA,region=uswest value=100 0
cpu,host=serverA,region=uswest value=50,val2=5  10
cpu,host=serverB,region=uswest value=25  0
mem,host=serverA value=25i 0
mem,host=serverB value=50i,val3=t 10
`)
	}

	for _, index := range RegisteredIndexes() {
		setup(index)
		for _, tt := range []struct {
			regex        string
			measurements []string
		}{
			{regex: `cpu`, measurements: []string{"cpu"}},
			{regex: `mem`, measurements: []string{"mem"}},
			{regex: `cpu|mem`, measurements: []string{"cpu", "mem"}},
			{regex: `gpu`, measurements: []string{}},
			{regex: `pu`, measurements: []string{"cpu"}},
			{regex: `p|m`, measurements: []string{"cpu", "mem"}},
		} {
			t.Run(index+"_"+tt.regex, func(t *testing.T) {
				re := regexp.MustCompile(tt.regex)
				measurements, err := sh.MeasurementNamesByRegex(re)
				if err != nil {
					t.Fatal(err)
				}

				mstrings := make([]string, 0, len(measurements))
				for _, name := range measurements {
					mstrings = append(mstrings, string(name))
				}
				sort.Strings(mstrings)
				if diff := cmp.Diff(tt.measurements, mstrings, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("unexpected measurements:\n%s", diff)
				}
			})
		}
		sh.Close()
	}
}

// TempShard represents a test wrapper for Shard that uses temporary
// filesystem paths.
type TempShard struct {
	*Shard
	path  string
	sfile *SeriesFile
}

// NewTempShard returns a new instance of TempShard with temp paths.
func NewTempShard(index string) *TempShard {
	// Create temporary path for data and WAL.
	dir, err := os.MkdirTemp("", "influxdb-tsdb-")
	if err != nil {
		panic(err)
	}

	// Create series file.
	sfile := NewSeriesFile(filepath.Join(dir, "db0", SeriesFileDirectory))
	sfile.Logger = logger.New(os.Stdout)
	if err := sfile.Open(); err != nil {
		panic(err)
	}

	// Build engine options.
	opt := NewEngineOptions()
	opt.IndexVersion = index
	opt.Config.WALDir = filepath.Join(dir, "wal")
	if index == InmemIndexName {
		opt.InmemIndex, _ = NewInmemIndex(path.Base(dir), sfile)
	}

	return &TempShard{
		Shard: NewShard(0,
			filepath.Join(dir, "data", "db0", "rp0", "1"),
			filepath.Join(dir, "wal", "db0", "rp0", "1"),
			sfile,
			opt,
		),
		sfile: sfile,
		path:  dir,
	}
}

func CloseShard(t testing.TB, sh *TempShard) {
	require.NoError(t, sh.Close(), "closing temporary shard")
}

// Close closes the shard and removes all underlying data.
func (sh *TempShard) Close() error {
	defer os.RemoveAll(sh.path)
	sh.sfile.Close()
	return sh.Shard.Close()
}

// MustWritePointsString parses the line protocol (with second precision) and
// inserts the resulting points into the shard. Panic on error.
func (sh *TempShard) MustWritePointsString(s string) {
	a, err := models.ParsePointsWithPrecision([]byte(strings.TrimSpace(s)), time.Time{}, "s")
	if err != nil {
		panic(err)
	}

	if err := sh.WritePoints(a, NoopStatsTracker()); err != nil {
		panic(err)
	}
}

func TestShard_TimeRange(t *testing.T) {
	for _, index := range RegisteredIndexes() {
		t.Run(index, func(t *testing.T) {
			sh := NewTempShard(index)
			defer CloseShard(t, sh)

			require.NoError(t, sh.Open())

			min, max, err := sh.TimeRange()
			require.NoError(t, err)
			require.Equal(t, int64(math.MaxInt64), min)
			require.Equal(t, int64(math.MinInt64), max)

			sh.MustWritePointsString(`
cpu value=100 1000000000
cpu value=200 2000000000
mem value=300 1500000000`)

			requireRange := func(expMin, expMax int64) {
				t.Helper()
				min, max, err := sh.TimeRange()
				require.NoError(t, err)
				require.Equal(t, expMin, min)
				require.Equal(t, expMax, max)
			}

			// The points are only in the cache.
			requireRange(1000000000000000000, 2000000000000000000)

			// Force flush WAL to TSM files
			require.NoError(t, sh.ScheduleFullCompaction())

			min, max, err = sh.TimeRange()
			require.NoError(t, err)
			require.Equal(t, int64(1000000000000000000), min)
			require.Equal(t, int64(2000000000000000000), max)

			// Cached points inside the TSM range do not change it, and points
			// on either side extend it.
			sh.MustWritePointsString(`cpu value=1 1600000000`)
			requireRange(1000000000000000000, 2000000000000000000)
			sh.MustWritePointsString(`cpu value=1 2100000000`)
			requireRange(1000000000000000000, 2100000000000000000)
			sh.MustWritePointsString(`mem value=1 900000000`)
			requireRange(900000000000000000, 2100000000000000000)
		})
	}
}

// A shard whose engine closed but was kept, as after a failed Close, must
// return an error and not an empty range.
func TestShard_TimeRange_EngineClosed(t *testing.T) {
	for _, index := range RegisteredIndexes() {
		t.Run(index, func(t *testing.T) {
			sh := NewTempShard(index)
			defer CloseShard(t, sh)
			require.NoError(t, sh.Open())
			sh.MustWritePointsString(`cpu value=100 1000000000`)
			require.NoError(t, sh.ScheduleFullCompaction())

			require.NoError(t, sh._engine.Close())
			_, _, err := sh.TimeRange()
			require.ErrorIs(t, err, ErrEngineClosed)
		})
	}
}

// While a shard closes, TimeRange returns either the full range or an error.
func TestShard_TimeRange_ConcurrentClose(t *testing.T) {
	const (
		rounds  = 25
		readers = 8
		minExp  = int64(1000000000000000000)
		maxExp  = int64(2000000000000000000)
	)
	for range rounds {
		func() {
			sh := NewTempShard(InmemIndexName)
			defer func() { require.NoError(t, os.RemoveAll(sh.path)) }()
			defer func() { require.NoError(t, sh.sfile.Close()) }()
			require.NoError(t, sh.Open())

			// One end of the range is in a TSM file and the other in the cache.
			sh.MustWritePointsString(`cpu value=1 1000000000`)
			require.NoError(t, sh.ScheduleFullCompaction())
			sh.MustWritePointsString(`cpu value=1 2000000000`)

			// Every reader completes a call before the close starts, then keeps
			// calling until it sees the shard closed.
			var ready, wg sync.WaitGroup
			ready.Add(readers)
			errC := make(chan error, readers)
			for range readers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for first := true; ; first = false {
						minT, maxT, err := sh.TimeRange()
						if first {
							ready.Done()
						}
						if errors.Is(err, ErrEngineClosed) {
							return
						}
						if err != nil || minT != minExp || maxT != maxExp {
							errC <- fmt.Errorf("got range [%d, %d], error: %v", minT, maxT, err)
							return
						}
					}
				}()
			}
			ready.Wait()
			closeErr := sh.Shard.Close()
			wg.Wait()
			close(errC)
			require.NoError(t, closeErr)
			for err := range errC {
				require.NoError(t, err)
			}
		}()
	}
}
