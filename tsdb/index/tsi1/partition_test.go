package tsi1_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/influxdata/influxdb/models"
	"github.com/influxdata/influxdb/tsdb"
	"github.com/influxdata/influxdb/tsdb/index/tsi1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPartition_Open(t *testing.T) {
	sfile := MustOpenSeriesFile()
	defer sfile.Close()

	// Opening a fresh index should set the MANIFEST version to current version.
	p := NewPartition(sfile.SeriesFile)
	t.Run("open new index", func(t *testing.T) {
		if err := p.Open(); err != nil {
			t.Fatal(err)
		}

		// Check version set appropriately.
		if got, exp := p.Manifest().Version, 1; got != exp {
			t.Fatalf("got index version %d, expected %d", got, exp)
		}
	})

	// Reopening an open index should return an error.
	t.Run("reopen open index", func(t *testing.T) {
		err := p.Open()
		if err == nil {
			p.Close()
			t.Fatal("didn't get an error on reopen, but expected one")
		}
		p.Close()
	})

	// Opening an incompatible index should return an error.
	incompatibleVersions := []int{-1, 0, 2}
	for _, v := range incompatibleVersions {
		t.Run(fmt.Sprintf("incompatible index version: %d", v), func(t *testing.T) {
			p = NewPartition(sfile.SeriesFile)
			// Manually create a MANIFEST file for an incompatible index version.
			mpath := filepath.Join(p.Path(), tsi1.ManifestFileName)
			m := tsi1.NewManifest(mpath)
			m.Levels = nil
			m.Version = v // Set example MANIFEST version.
			if _, err := m.Write(); err != nil {
				t.Fatal(err)
			}

			// Log the MANIFEST file.
			data, err := os.ReadFile(mpath)
			if err != nil {
				panic(err)
			}
			t.Logf("Incompatible MANIFEST: %s", data)

			// Opening this index should return an error because the MANIFEST has an
			// incompatible version.
			err = p.Open()
			if !errors.Is(err, tsi1.ErrIncompatibleVersion) {
				p.Close()
				t.Fatalf("got error %v, expected %v", err, tsi1.ErrIncompatibleVersion)
			}
		})
	}
}

// TestPartition_Open_RemovesNonManifestFiles checks that Open removes files in
// the partition directory that the manifest does not name, such as the partial
// output of an interrupted compaction, and only files in that directory: the
// sweep once removed by bare file name, relative to the working directory.
func TestPartition_Open_RemovesNonManifestFiles(t *testing.T) {
	const orphan = "L2-00000099.tsi"

	// closedPartition returns a closed partition holding measurement cpu, and
	// the names of the files its manifest names.
	closedPartition := func(t *testing.T) (*Partition, []string) {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })
		p := MustOpenPartition(sfile.SeriesFile)
		t.Cleanup(func() { require.NoError(t, os.RemoveAll(p.Path()), "removing partition dir") })
		// Runs before the removal above. Close is a no-op if already closed.
		t.Cleanup(func() { require.NoError(t, p.Partition.Close(), "closing partition") })

		// Long age so the series stays in the active log file.
		p.Partition.SetMaxLogFileAge(time.Hour)
		_, err := p.CreateSeriesListIfNotExists(
			[][]byte{[]byte("cpu")},
			[]models.Tags{models.NewTags(map[string]string{"region": "east"})},
			notrack)
		require.NoError(t, err, "creating series")
		require.NoError(t, p.Partition.Close(), "closing partition")
		named := partitionDirNames(t, p.Partition)
		require.NotEmpty(t, named, "no files named by the manifest")
		return p, named
	}
	// reopen opens p's directory as a new Partition, the way a restart does.
	reopen := func(t *testing.T, p *Partition) *tsi1.Partition {
		reopened := tsi1.NewPartition(p.SeriesFile(), p.Path())
		require.NoError(t, reopened.Open(), "reopening partition")
		t.Cleanup(func() { require.NoError(t, reopened.Close(), "closing reopened partition") })
		return reopened
	}
	requireCPU := func(t *testing.T, p *tsi1.Partition) {
		exists, err := p.MeasurementExists([]byte("cpu"))
		require.NoError(t, err, "looking up measurement")
		require.True(t, exists, "measurement lost across reopen")
	}

	t.Run("orphan removed", func(t *testing.T) {
		p, named := closedPartition(t)
		// A file of the same name in the working directory must survive.
		t.Chdir(t.TempDir())
		require.NoError(t, os.WriteFile(orphan, []byte("decoy"), 0o600), "writing decoy")
		orphanPath := filepath.Join(p.Path(), orphan)
		require.NoError(t, os.WriteFile(orphanPath, []byte("partial"), 0o600), "writing orphan")

		reopened := reopen(t, p)
		require.NoFileExists(t, orphanPath, "file not named by the manifest survived Open")
		require.FileExists(t, orphan, "Open removed a file outside the partition directory")
		require.Subset(t, partitionDirNames(t, reopened), named, "Open removed files the manifest names")
		requireCPU(t, reopened)
	})

	// Without a manifest nothing says which files are leftovers, so Open must
	// not treat them all as such.
	t.Run("missing manifest keeps files", func(t *testing.T) {
		p, named := closedPartition(t)
		require.NoError(t, os.Remove(filepath.Join(p.Path(), tsi1.ManifestFileName)), "removing manifest")

		reopened := reopen(t, p)
		require.Subset(t, partitionDirNames(t, reopened), named, "Open removed files when the manifest was missing")
		// Names alone prove nothing: Open creates a log file under the name the
		// swept one had. The series it held must still be there.
		requireCPU(t, reopened)
	})

	t.Run("failed removal does not fail open", func(t *testing.T) {
		if runtime.GOOS == "windows" || os.Geteuid() == 0 {
			t.Skip("needs directory permissions that stop a removal")
		}
		p, named := closedPartition(t)
		// A read-only directory with a file in it cannot be emptied.
		stuck := filepath.Join(p.Path(), "stuck")
		require.NoError(t, os.Mkdir(stuck, 0o700), "creating directory")
		require.NoError(t, os.WriteFile(filepath.Join(stuck, "f"), nil, 0o600), "writing file")
		require.NoError(t, os.Chmod(stuck, 0o500), "making directory read-only")
		// Runs before the cleanup that removes the partition directory.
		t.Cleanup(func() { require.NoError(t, os.Chmod(stuck, 0o700), "restoring directory mode") })
		orphanPath := filepath.Join(p.Path(), orphan)
		require.NoError(t, os.WriteFile(orphanPath, []byte("partial"), 0o600), "writing orphan")

		reopened := reopen(t, p)
		require.DirExists(t, stuck, "setup: directory was removable")
		require.NoFileExists(t, orphanPath, "sweep stopped at the file it could not remove")
		require.Subset(t, partitionDirNames(t, reopened), named, "Open removed files the manifest names")
		requireCPU(t, reopened)
	})
}

func TestPartition_Manifest(t *testing.T) {
	t.Run("current MANIFEST", func(t *testing.T) {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() {
			if err := sfile.Close(); err != nil {
				t.Fatalf("error closing series file %v", err)
			}
		})

		p := MustOpenPartition(sfile.SeriesFile)
		t.Cleanup(func() {
			if err := p.Close(); err != nil {
				t.Fatalf("error closing partition %v", err)
			}
		})

		if got, exp := p.Manifest().Version, tsi1.Version; got != exp {
			t.Fatalf("got MANIFEST version %d, expected %d", got, exp)
		}
	})
}

var badManifestPath string = filepath.Join(os.DevNull, tsi1.ManifestFileName)

func TestPartition_Manifest_Write_Fail(t *testing.T) {
	t.Run("write MANIFEST", func(t *testing.T) {
		m := tsi1.NewManifest(badManifestPath)
		_, err := m.Write()
		if !errors.Is(err, syscall.ENOTDIR) {
			t.Fatalf("expected: syscall.ENOTDIR, got %T: %v", err, err)
		}
	})
}

func TestPartition_PrependLogFile_Write_Fail(t *testing.T) {
	t.Run("write MANIFEST", func(t *testing.T) {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() {
			if err := sfile.Close(); err != nil {
				t.Fatalf("error closing series file %v", err)
			}
		})
		p := MustOpenPartition(sfile.SeriesFile)
		t.Cleanup(func() {
			if err := p.Close(); err != nil {
				t.Fatalf("error closing partition: %v", err)
			}
		})
		p.Partition.SetMaxLogFileSize(-1)
		fileN := p.FileN()
		p.CheckLogFile()
		if fileN >= p.FileN() {
			t.Fatalf("manifest write prepending log file should have succeeded but number of files did not change correctly: expected more than %d files, got %d files", fileN, p.FileN())
		}
		p.SetManifestPathForTest(badManifestPath)
		fileN = p.FileN()
		p.CheckLogFile()
		if fileN != p.FileN() {
			t.Fatalf("manifest write prepending log file should have failed, but number of files changed: expected %d files, got %d files", fileN, p.FileN())
		}
	})
}

func TestPartition_Compact_Write_Fail(t *testing.T) {
	t.Run("write MANIFEST", func(t *testing.T) {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() {
			if err := sfile.Close(); err != nil {
				t.Fatalf("error closing series file %v", err)
			}
		})

		p := MustOpenPartition(sfile.SeriesFile)
		t.Cleanup(func() { require.NoError(t, p.Close(), "error closing partition") })

		// Long age so writing a series does not auto-roll the active log file
		// (a bare Partition has maxLogFileAge == 0, which compacts any non-empty log).
		p.Partition.SetMaxLogFileAge(time.Hour)

		// Seed one series so the active log file is non-empty.
		_, err := p.CreateSeriesListIfNotExists(
			[][]byte{[]byte("cpu")},
			[]models.Tags{models.NewTags(map[string]string{"region": "east"})},
			notrack)
		require.NoError(t, err, "creating series")

		// Size threshold 1: the populated log needs compaction, but a freshly
		// rolled EMPTY log (size 0 < 1) does not, so the async re-trigger chain
		// settles and the count cannot grow past fileN+1 under any interleaving.
		p.Partition.SetMaxLogFileSize(1)
		fileN := p.FileN()
		p.Compact()
		require.NoError(t, p.Wait(context.Background())) // settles; cannot re-trigger because the rolled log is empty
		require.Equal(t, fileN+1, p.FileN(),
			"manifest write in compaction should have succeeded and changed the file count")

		// Part 2: a failing MANIFEST write during the roll must roll back, leaving
		// the count unchanged. Raise the threshold so the next write doesn't roll,
		// then shrink it again so the populated log needs compaction.
		p.Partition.SetMaxLogFileSize(tsdb.DefaultMaxIndexLogFileSize)
		_, err = p.CreateSeriesListIfNotExists(
			[][]byte{[]byte("mem")},
			[]models.Tags{models.NewTags(map[string]string{"region": "west"})},
			notrack)
		require.NoError(t, err, "creating second series")
		p.Partition.SetMaxLogFileSize(1)

		p.SetManifestPathForTest(badManifestPath)
		fileN = p.FileN()
		p.Compact()
		require.NoError(t, p.Wait(context.Background()))
		require.Equal(t, fileN, p.FileN(),
			"failed manifest write must not change the file count")
	})
}

// openPartitionWithRetainedLog opens a partition holding one series in its
// active log file, retains the file set the way a series deletion iterator does,
// and compacts the log file. It returns once the compaction has swapped the log
// file out of the file set, along with a func releasing the retained set and
// the replaced path. Cleanup releases the set and closes the partition even if
// the test fails first; release may be called more than once.
func openPartitionWithRetainedLog(t *testing.T) (*Partition, func(), string) {
	t.Helper()
	sfile := MustOpenSeriesFile()
	t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })

	p := MustOpenPartition(sfile.SeriesFile)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(p.Path()), "removing partition dir") })
	// Runs before the removal above. Close is a no-op if the test closed it.
	t.Cleanup(func() { require.NoError(t, p.Partition.Close(), "closing partition") })

	// Long age so writing a series does not auto-roll the active log file.
	p.Partition.SetMaxLogFileAge(time.Hour)
	_, err := p.CreateSeriesListIfNotExists(
		[][]byte{[]byte("cpu")},
		[]models.Tags{models.NewTags(map[string]string{"region": "east"})},
		notrack)
	require.NoError(t, err, "creating series")

	// Stand-in for the series iterator built by DeleteMeasurement/DeleteSeries.
	fs, err := p.RetainFileSet()
	require.NoError(t, err, "retaining file set")
	release := sync.OnceFunc(fs.Release)
	// Runs before the partition Close above, which would wait on this reader.
	t.Cleanup(release)
	files := fs.Files()
	require.Len(t, files, 1, "expected only the active log file")
	logPath := files[0].Path()
	require.Equal(t, tsi1.LogFileExt, filepath.Ext(logPath))

	p.Partition.SetMaxLogFileSize(1)
	p.Compact()
	// FileN changes when the active log rolls, before the compaction swap, so
	// wait for the old log to leave the file set instead.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		cur, err := p.RetainFileSet()
		if !assert.NoError(c, err, "retaining current file set") {
			return
		}
		defer cur.Release()
		for _, f := range cur.Files() {
			assert.NotEqual(c, logPath, f.Path(), "replaced log file still in the file set")
		}
	}, 10*time.Second, time.Millisecond, "log compaction never swapped in its index file")
	return p, release, logPath
}

// waiter is what Partition and Index have in common for the Wait tests.
type waiter interface {
	Wait(ctx context.Context) error
	HoldCompactionForTest() (release func())
}

// checkWaitCancellable checks that w.Wait returns the cause of its context's
// cancellation while a compaction is outstanding, and nil once it is not.
func checkWaitCancellable(t *testing.T, w waiter) {
	t.Helper()
	release := sync.OnceFunc(w.HoldCompactionForTest())
	// Runs before the cleanup that closes w, which waits for the same count.
	t.Cleanup(release)

	errStop := errors.New("stop waiting")
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)
	waited := make(chan error, 1)
	go func() { waited <- w.Wait(ctx) }()
	select {
	case err := <-waited:
		require.FailNow(t, "Wait returned while a compaction was outstanding", "err: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	cancel(errStop)
	select {
	case err := <-waited:
		require.ErrorIs(t, err, errStop, "cancelled Wait")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "Wait did not return after its context was cancelled")
	}

	// A wait that is not cancelled still ends when the compaction does.
	go func() { waited <- w.Wait(context.Background()) }()
	release()
	select {
	case err := <-waited:
		require.NoError(t, err, "Wait after the compaction finished")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "Wait did not return after the compaction finished")
	}
}

// TestPartition_Wait_Cancel checks that cancelling its context ends
// Partition.Wait, which otherwise has no time limit.
func TestPartition_Wait_Cancel(t *testing.T) {
	sfile := MustOpenSeriesFile()
	t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })
	p := MustOpenPartition(sfile.SeriesFile)
	t.Cleanup(func() { require.NoError(t, p.Close(), "closing partition") })

	checkWaitCancellable(t, p)
}

// TestIndex_Wait_Cancel checks that cancelling its context ends Index.Wait
// when one of the index's partitions is what it is waiting for.
func TestIndex_Wait_Cancel(t *testing.T) {
	idx := MustOpenIndex(tsi1.DefaultPartitionN)
	t.Cleanup(func() { require.NoError(t, idx.Close(), "closing index") })

	checkWaitCancellable(t, idx)
}

// TestPartition_Wait_NotBlockedByReader is the regression test for a deadlock
// between series deletion and compaction: deletion holds a file set reference
// and then calls Wait(), while the compaction it waits on blocks closing the
// file that reference pins.
func TestPartition_Wait_NotBlockedByReader(t *testing.T) {
	p, release, logPath := openPartitionWithRetainedLog(t)

	p.DisableCompactions()
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		assert.NoError(t, p.Wait(context.Background()))
	}()
	select {
	case <-waited:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "Partition.Wait() blocked on a file set held by a reader")
	}

	_, err := os.Stat(logPath)
	require.NoError(t, err, "replaced log file removed while a reader still holds it")

	release()
	require.Eventually(t, func() bool {
		_, err := os.Stat(logPath)
		return errors.Is(err, os.ErrNotExist)
	}, 10*time.Second, time.Millisecond, "replaced log file not removed after the reader released it")

	p.EnableCompactions()
	require.NoError(t, p.Partition.Close(), "closing partition")
}

// TestPartition_Close_WaitsForReclaim checks that Close still waits for
// compaction goroutines to close and remove the files they replaced.
func TestPartition_Close_WaitsForReclaim(t *testing.T) {
	p, release, logPath := openPartitionWithRetainedLog(t)

	closed := make(chan error, 1)
	go func() { closed <- p.Partition.Close() }()

	select {
	case err := <-closed:
		require.FailNow(t, "Partition.Close() returned while a replaced file was still referenced", "err: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	_, err := os.Stat(logPath)
	require.NoError(t, err, "replaced log file removed while a reader still holds it")

	release()
	select {
	case err := <-closed:
		require.NoError(t, err, "closing partition")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "Partition.Close() did not return after the reader released its file set")
	}
	_, err = os.Stat(logPath)
	require.ErrorIs(t, err, os.ErrNotExist, "replaced log file still on disk after Close")
}

// openPartitionWithLevelOneFiles opens a partition and compacts one log file at
// a time until two level 1 index files sit next to each other, which is what a
// level compaction picks up. It returns with compactions disabled, so that
// compaction has not started, and with the number of measurements written
// (named m0, m1, ...). Cleanup closes the partition and removes its directory.
func openPartitionWithLevelOneFiles(t *testing.T, sfile *tsdb.SeriesFile) (*Partition, int) {
	t.Helper()
	p := MustOpenPartition(sfile)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(p.Path()), "removing partition dir") })
	// Runs before the removal above. Close is a no-op if the test closed it.
	t.Cleanup(func() { require.NoError(t, p.Partition.Close(), "closing partition") })

	// Long age so writing a series does not auto-roll the active log file.
	p.Partition.SetMaxLogFileAge(time.Hour)

	// Two rounds are enough unless the compaction that Open starts in the
	// background lands between a round's install and its DisableCompactions and
	// merges the pair early. It runs once, so two more rounds rebuild the pair.
	const maxRounds = 5
	for round := range maxRounds {
		// Raise the threshold so the write does not roll the log by itself.
		p.Partition.SetMaxLogFileSize(tsdb.DefaultMaxIndexLogFileSize)
		_, err := p.CreateSeriesListIfNotExists(
			[][]byte{[]byte(fmt.Sprintf("m%d", round))},
			[]models.Tags{models.NewTags(map[string]string{"region": "east"})},
			notrack)
		require.NoError(t, err, "creating series")

		// Pin the log file so its compaction installs the level 1 file and then
		// blocks closing the log, before it looks for a level compaction.
		fs, err := p.RetainFileSet()
		require.NoError(t, err, "retaining file set")
		release := sync.OnceFunc(fs.Release)
		t.Cleanup(release)
		var logPath string
		for _, f := range fs.Files() {
			if f.Level() == 0 {
				require.Empty(t, logPath, "expected only the active log file at level 0")
				logPath = f.Path()
			}
		}
		require.NotEmpty(t, logPath, "no active log file")

		p.Partition.SetMaxLogFileSize(1)
		p.Compact()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			cur, err := p.RetainFileSet()
			if !assert.NoError(c, err, "retaining current file set") {
				return
			}
			defer cur.Release()
			for _, f := range cur.Files() {
				assert.NotEqual(c, logPath, f.Path(), "replaced log file still in the file set")
			}
		}, 10*time.Second, time.Millisecond, "log compaction never swapped in its index file")

		p.DisableCompactions()
		release()
		require.Eventually(t, func() bool { return p.RunningCompactionN() == 0 },
			10*time.Second, time.Millisecond, "compaction goroutines did not exit")

		cur, err := p.RetainFileSet()
		require.NoError(t, err, "retaining current file set")
		levelOneN := len(cur.LastContiguousIndexFilesByLevel(1))
		cur.Release()
		if levelOneN == 2 {
			return p, round + 1
		}
		p.EnableCompactions()
	}
	require.FailNow(t, "could not build two adjacent level 1 index files")
	return nil, 0
}

// TestPartition_CompactToLevel_ContinuesPastFailure checks that a level
// compaction which cannot close or cannot remove one of the files it replaced
// still closes and removes the rest.
func TestPartition_CompactToLevel_ContinuesPastFailure(t *testing.T) {
	// run starts a level compaction of two files, holds it at the point where it
	// is about to close the first, calls inject on that file and lets it go. It
	// returns the first file's path once the second has been removed.
	run := func(t *testing.T, inject func(t *testing.T, first *tsi1.IndexFile)) (*Partition, string) {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })
		p, _ := openPartitionWithLevelOneFiles(t, sfile.SeriesFile)

		// The reference makes the compaction block closing files[0], the first
		// file its cleanup loop visits, after it has installed its output.
		fs, err := p.RetainFileSet()
		require.NoError(t, err, "retaining file set")
		release := sync.OnceFunc(fs.Release)
		t.Cleanup(release)
		files := fs.LastContiguousIndexFilesByLevel(1)
		require.Len(t, files, 2, "level 1 files to compact")
		first, second := files[0], files[1]
		firstPath, secondPath := first.Path(), second.Path()

		p.EnableCompactions()
		p.Compact()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, p.Wait(ctx), "waiting for the level compaction to install")

		cur, err := p.RetainFileSet()
		require.NoError(t, err, "retaining current file set")
		var paths []string
		for _, f := range cur.Files() {
			paths = append(paths, f.Path())
		}
		cur.Release()
		require.NotContains(t, paths, firstPath, "level compaction did not replace its first input")
		require.NotContains(t, paths, secondPath, "level compaction did not replace its second input")
		require.FileExists(t, secondPath, "replaced file removed while a reader still holds it")

		inject(t, first)
		release()

		require.Eventually(t, func() bool {
			_, err := os.Stat(secondPath)
			return errors.Is(err, os.ErrNotExist)
		}, 10*time.Second, time.Millisecond,
			"compaction stopped at the failing file and left the next one on disk")
		return p, firstPath
	}

	t.Run("close fails", func(t *testing.T) {
		var unmap func() error
		p, firstPath := run(t, func(t *testing.T, first *tsi1.IndexFile) {
			unmap = first.FailCloseForTest()
		})
		require.NoError(t, p.Partition.Close(), "closing partition")
		// Close waited for the compaction goroutine, so its verdict on the
		// first file is final: a file that did not close is not removed.
		require.FileExists(t, firstPath, "file removed although closing it failed")
		require.NoError(t, unmap(), "unmapping the file whose close was made to fail")
	})

	t.Run("remove fails", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("a mapped file cannot be removed out from under the compaction on Windows")
		}
		p, _ := run(t, func(t *testing.T, first *tsi1.IndexFile) {
			// The compaction's own os.Remove then fails with ENOENT.
			require.NoError(t, os.Remove(first.Path()), "removing first file ahead of the compaction")
		})
		require.NoError(t, p.Partition.Close(), "closing partition")
	})
}

// partitionDirNames returns the names of the files in p's directory other than
// the manifest.
func partitionDirNames(t *testing.T, p *tsi1.Partition) []string {
	t.Helper()
	names, err := readPartitionDirNames(p)
	require.NoError(t, err)
	return names
}

// readPartitionDirNames is partitionDirNames for goroutines other than the
// test's, which must not fail the test themselves.
func readPartitionDirNames(p *tsi1.Partition) ([]string, error) {
	entries, err := os.ReadDir(p.Path())
	if err != nil {
		return nil, fmt.Errorf("reading partition dir: %w", err)
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.Name() != tsi1.ManifestFileName {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// TestPartition_Close_RacesStartingCompaction closes partitions at the same
// moment compactions are requested on them: half have a log file to compact and
// half have two level 1 files to merge. Whichever side wins, Close must return
// with no compaction goroutine left, nothing may touch the directory
// afterwards, and the partition must reopen with everything written to it.
func TestPartition_Close_RacesStartingCompaction(t *testing.T) {
	const (
		partitionN = 16
		compactorN = 3
		perPart    = compactorN + 1 // plus the closer
		total      = partitionN * perPart
	)

	// Create test data upfront.
	type racer struct {
		p            *Partition
		sfile        *tsdb.SeriesFile
		measurementN int
		before       []string // manifest files before the race
		closeErr     error
		afterClose   []string // directory right after Close returned
		afterErr     error    // from reading afterClose
	}
	racers := make([]*racer, partitionN)
	for i := range racers {
		sfile := MustOpenSeriesFile()
		t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })
		r := &racer{sfile: sfile.SeriesFile}
		if i%2 == 0 {
			// A level compaction is waiting to start.
			r.p, r.measurementN = openPartitionWithLevelOneFiles(t, sfile.SeriesFile)
		} else {
			// A log compaction is waiting to start.
			r.p = MustOpenPartition(sfile.SeriesFile)
			t.Cleanup(func() { require.NoError(t, os.RemoveAll(r.p.Path()), "removing partition dir") })
			t.Cleanup(func() { require.NoError(t, r.p.Partition.Close(), "closing partition") })
			r.p.Partition.SetMaxLogFileAge(time.Hour)
			_, err := r.p.CreateSeriesListIfNotExists(
				[][]byte{[]byte("m0")},
				[]models.Tags{models.NewTags(map[string]string{"region": "east"})},
				notrack)
			require.NoError(t, err, "creating series")
			r.measurementN = 1
			r.p.DisableCompactions()
			r.p.Partition.SetMaxLogFileSize(1)
		}
		fs, err := r.p.RetainFileSet()
		require.NoError(t, err, "retaining file set")
		for _, f := range fs.Files() {
			r.before = append(r.before, filepath.Base(f.Path()))
		}
		fs.Release()
		racers[i] = r
	}

	var mu sync.RWMutex
	var concurrency, maxConcurrency atomic.Int64
	// The start gate alone does not make every goroutine overlap, so each one
	// also waits here until all of them have arrived.
	proceed := make(chan struct{})
	enter := func() {
		c := concurrency.Add(1)
		for {
			old := maxConcurrency.Load()
			if c <= old || maxConcurrency.CompareAndSwap(old, c) {
				break
			}
		}
		if c == total {
			close(proceed)
		}
		<-proceed
	}

	var wg sync.WaitGroup
	mu.Lock()
	for _, r := range racers {
		for range compactorN {
			wg.Add(1)
			go func() {
				mu.RLock()
				defer mu.RUnlock()
				defer wg.Done()
				enter()
				defer concurrency.Add(-1)
				r.p.EnableCompactions()
				r.p.Compact()
			}()
		}
		wg.Add(1)
		go func() {
			mu.RLock()
			defer mu.RUnlock()
			defer wg.Done()
			enter()
			defer concurrency.Add(-1)
			r.closeErr = r.p.Partition.Close()
			r.afterClose, r.afterErr = readPartitionDirNames(r.p.Partition)
		}()
	}
	mu.Unlock() // Release to start all goroutines simultaneously

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "deadlock: Close and Compact did not all return")
	}
	t.Logf("max concurrency: %d", maxConcurrency.Load())
	require.Equal(t, int64(total), maxConcurrency.Load(), "goroutines did not all overlap")

	var installedN int
	for i, r := range racers {
		require.NoError(t, r.closeErr, "closing partition %d", i)
		require.NoError(t, r.afterErr, "partition %d: listing directory after Close", i)
		require.Zero(t, r.p.CurrentCompactionN(), "partition %d: compaction still installing after Close", i)
		require.Zero(t, r.p.RunningCompactionN(), "partition %d: compaction goroutine alive after Close", i)

		// An interrupted compaction may leave partial output behind for the next
		// Open to sweep, so the directory can hold more than the manifest names,
		// never less.
		m, _, err := tsi1.ReadManifestFile(filepath.Join(r.p.Path(), tsi1.ManifestFileName))
		require.NoError(t, err, "partition %d: reading manifest", i)
		require.Subset(t, r.afterClose, m.Files, "partition %d: manifest names files missing from disk", i)
		// Only reports which side of the race won; either is correct.
		slices.Sort(r.before)
		after := slices.Sorted(slices.Values(m.Files))
		if !slices.Equal(r.before, after) {
			installedN++
		}
	}
	t.Logf("%d of %d partitions installed a compaction before Close returned", installedN, partitionN)

	for i, r := range racers {
		// Every Close has returned by now, some of them a while ago.
		require.ElementsMatch(t, r.afterClose, partitionDirNames(t, r.p.Partition),
			"partition %d: directory changed after Close returned", i)

		// Reopen as a new Partition, the way a restart does.
		p := tsi1.NewPartition(r.sfile, r.p.Path())
		require.NoError(t, p.Open(), "reopening partition %d", i)
		for n := range r.measurementN {
			name := fmt.Sprintf("m%d", n)
			exists, err := p.MeasurementExists([]byte(name))
			require.NoError(t, err, "partition %d: looking up %s", i, name)
			require.True(t, exists, "partition %d: measurement %s lost", i, name)
		}
		// Quiesce before Close so no compaction is interrupted this time; Open
		// swept whatever the race left, so disk and manifest must now agree.
		p.DisableCompactions()
		require.NoError(t, p.Wait(context.Background()), "partition %d: waiting for compactions", i)
		require.NoError(t, p.Close(), "closing reopened partition %d", i)
		m, _, err := tsi1.ReadManifestFile(filepath.Join(p.Path(), tsi1.ManifestFileName))
		require.NoError(t, err, "partition %d: reading manifest after reopen", i)
		require.ElementsMatch(t, m.Files, partitionDirNames(t, p),
			"partition %d: files on disk do not match the manifest after reopen", i)
	}
}

// TestPartition_Wait_ReadersAndDeleters_Stress runs writers that force a log
// compaction on every series, readers that hold file sets, and deleters that
// hold a file set and then Wait(), which is the deletion shape that deadlocked.
func TestPartition_Wait_ReadersAndDeleters_Stress(t *testing.T) {
	const (
		writerN       = 2
		readerN       = 4
		deleterN      = 2
		seriesPerWrtr = 200
		total         = writerN + readerN + deleterN
	)

	sfile := MustOpenSeriesFile()
	t.Cleanup(func() { require.NoError(t, sfile.Close(), "closing series file") })
	p := MustOpenPartition(sfile.SeriesFile)
	stop := make(chan struct{})
	stopWorkers := sync.OnceFunc(func() { close(stop) })
	// Close is a no-op if the test closed it. It is bounded so a deadlocked
	// partition fails cleanup instead of hanging the package, and the directory
	// is only removed once nothing can still be writing to it.
	t.Cleanup(func() {
		stopWorkers()
		closed := make(chan error, 1)
		go func() { closed <- p.Partition.Close() }()
		select {
		case err := <-closed:
			require.NoError(t, err, "closing partition")
			require.NoError(t, os.RemoveAll(p.Path()), "removing partition dir")
		case <-time.After(10 * time.Second):
			require.FailNow(t, "partition Close did not return; leaving "+p.Path()+" in place")
		}
	})
	p.Partition.SetMaxLogFileAge(time.Hour)
	p.Partition.SetMaxLogFileSize(1)

	// Create test data upfront.
	names := make([][][]byte, writerN)
	tags := make([][]models.Tags, writerN)
	for w := range writerN {
		for i := range seriesPerWrtr {
			names[w] = append(names[w], []byte("cpu"))
			tags[w] = append(tags[w], models.NewTags(map[string]string{
				"host": fmt.Sprintf("w%d-h%d", w, i),
			}))
		}
	}

	var concurrency, maxConcurrency atomic.Int64
	var arrived sync.WaitGroup
	proceed := make(chan struct{})
	arrived.Add(total)
	go func() {
		arrived.Wait()
		close(proceed)
	}()
	enter := func() {
		c := concurrency.Add(1)
		for old := maxConcurrency.Load(); c > old && !maxConcurrency.CompareAndSwap(old, c); old = maxConcurrency.Load() {
		}
		arrived.Done()
		<-proceed
	}

	errs := make(chan error, total)
	var writers, others sync.WaitGroup
	for w := range writerN {
		writers.Add(1)
		go func() {
			defer writers.Done()
			enter()
			defer concurrency.Add(-1)
			for i := range seriesPerWrtr {
				if _, err := p.CreateSeriesListIfNotExists(names[w][i:i+1], tags[w][i:i+1], notrack); err != nil {
					errs <- fmt.Errorf("writer %d series %d: %w", w, i, err)
					return
				}
			}
		}()
	}
	for r := range readerN {
		others.Add(1)
		go func() {
			defer others.Done()
			enter()
			defer concurrency.Add(-1)
			for {
				select {
				case <-stop:
					return
				default:
				}
				fs, err := p.RetainFileSet()
				if err != nil {
					errs <- fmt.Errorf("reader %d: %w", r, err)
					return
				}
				time.Sleep(50 * time.Microsecond)
				fs.Release()
			}
		}()
	}
	for d := range deleterN {
		others.Add(1)
		go func() {
			defer others.Done()
			enter()
			defer concurrency.Add(-1)
			for {
				select {
				case <-stop:
					return
				default:
				}
				fs, err := p.RetainFileSet()
				if err != nil {
					errs <- fmt.Errorf("deleter %d: %w", d, err)
					return
				}
				p.DisableCompactions()
				waitErr := p.Wait(context.Background())
				fs.Release()
				p.EnableCompactions()
				if waitErr != nil {
					errs <- fmt.Errorf("deleter %d: %w", d, waitErr)
					return
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		writers.Wait()
		stopWorkers()
		others.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "deadlock: writers, readers and deleters did not finish")
	}
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	t.Logf("max concurrency: %d", maxConcurrency.Load())
	require.Equal(t, int64(total), maxConcurrency.Load(), "goroutines did not all overlap")

	// Quiesce before Close: a compaction interrupted by Close leaves its partial
	// output on disk until the next Open sweeps it, which is not what this
	// checks. Close itself must still wait for replaced files to be removed.
	p.DisableCompactions()
	require.NoError(t, p.Wait(context.Background()))
	require.NoError(t, p.Partition.Close(), "closing partition")

	// Every file left on disk must be named by the manifest.
	m, _, err := tsi1.ReadManifestFile(filepath.Join(p.Path(), tsi1.ManifestFileName))
	require.NoError(t, err, "reading manifest")
	entries, err := os.ReadDir(p.Path())
	require.NoError(t, err, "reading partition dir")
	var onDisk []string
	for _, e := range entries {
		if e.Name() != tsi1.ManifestFileName {
			onDisk = append(onDisk, e.Name())
		}
	}
	require.ElementsMatch(t, m.Files, onDisk, "files on disk do not match the manifest")
}

// Partition is a test wrapper for tsi1.Partition.
type Partition struct {
	*tsi1.Partition
}

// NewPartition returns a new instance of Partition at a temporary path.
func NewPartition(sfile *tsdb.SeriesFile) *Partition {
	return &Partition{Partition: tsi1.NewPartition(sfile, MustTempPartitionDir())}
}

// MustOpenPartition returns a new, open index. Panic on error.
func MustOpenPartition(sfile *tsdb.SeriesFile) *Partition {
	p := NewPartition(sfile)
	if err := p.Open(); err != nil {
		panic(err)
	}
	return p
}

// Close closes and removes the index directory.
func (p *Partition) Close() error {
	defer os.RemoveAll(p.Path())
	return p.Partition.Close()
}

// Reopen closes and opens the index.
func (p *Partition) Reopen() error {
	if err := p.Partition.Close(); err != nil {
		return err
	}

	sfile, path := p.SeriesFile(), p.Path()
	p.Partition = tsi1.NewPartition(sfile, path)
	return p.Open()
}
