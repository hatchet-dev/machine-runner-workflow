package agent

import (
	"context"
	"encoding/csv"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
)

const containerA = "abababababababababababababababababababababababababababababababab"

// writeProc builds a fake /proc with two processes: pid 100 "postgres" in a
// container and pid 200 "hatchet-lite" on the host. jiffies and io counters
// are parameters so a second call can advance them.
func writeProc(t *testing.T, root string, total, totalBusy, pgJiffies, hlJiffies, pgWrite uint64) {
	t.Helper()
	idle := total - totalBusy
	// 2 cpus: user nice system idle iowait irq softirq steal
	stat := "cpu  " + u(totalBusy/2) + " 0 " + u(totalBusy/2) + " " + u(idle) + " 0 0 0 0 0 0\n" +
		"cpu0 0 0 0 0 0 0 0 0 0 0\ncpu1 0 0 0 0 0 0 0 0 0 0\n"
	require.NoError(t, os.WriteFile(filepath.Join(root, "stat"), []byte(stat), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(root, "meminfo"), []byte("MemTotal:       32000000 kB\nMemFree:         1000000 kB\nMemAvailable:   24000000 kB\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(root, "diskstats"), []byte(
		" 259       0 nvme0n1 10 0 "+u(pgWrite/512*2)+" 0 20 0 "+u(pgWrite/512*4)+" 0 0 0 0\n"+
			" 259       1 nvme0n1p1 10 0 999999 0 20 0 999999 0 0 0 0\n"), 0o644))
	require.NoError(t, os.MkdirAll(filepath.Join(root, "net"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(root, "net", "dev"), []byte(
		"Inter-|   Receive                                                |  Transmit\n face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed\n"+
			"    lo: 5000 1 0 0 0 0 0 0 5000 1 0 0 0 0 0 0\n"+
			"  ens5: "+u(pgWrite*10)+" 1 0 0 0 0 0 0 "+u(pgWrite*3)+" 1 0 0 0 0 0 0\n"), 0o644))

	writeProcEntry(t, root, 100, "postgres", pgJiffies, 100000, containerA, pgWrite, "postgres: writer")
	writeProcEntry(t, root, 101, "postgres", pgJiffies/4, 50000, containerA, 0, "postgres: checkpointer")
	writeProcEntry(t, root, 200, "hatchet-lite", hlJiffies, 200000, "", 0, "/hatchet-lite --config /config")
	writeProcEntry(t, root, 300, "sleep", 0, 10, "", 0, "sleep 1")
}

// writeProcEntry writes one /proc/<pid> directory into the fake /proc.
func writeProcEntry(t *testing.T, root string, pid int, comm string, jiffies uint64, rssPages int64, container string, write uint64, cmdline string) {
	t.Helper()
	dir := filepath.Join(root, u(uint64(pid)))
	require.NoError(t, os.MkdirAll(dir, 0o755))
	// pid (comm) S ppid pgrp session tty tpgid flags minflt cminflt majflt cmajflt utime stime ...
	statLine := u(uint64(pid)) + " (" + comm + ") S 1 1 1 0 -1 4194560 100 0 0 0 " + u(jiffies/2) + " " + u(jiffies-jiffies/2) + " 0 0 20 0 1 0 100 1000000 " + u(uint64(rssPages)) + "\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, "stat"), []byte(statLine), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "statm"), []byte("250000 "+u(uint64(rssPages))+" 100 1 0 1 0\n"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "io"), []byte("rchar: 1\nwchar: 1\nsyscr: 1\nsyscw: 1\nread_bytes: 0\nwrite_bytes: "+u(write)+"\ncancelled_write_bytes: 0\n"), 0o644))
	cg := "0::/system.slice\n"
	if container != "" {
		cg = "0::/system.slice/docker-" + container + ".scope\n"
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cgroup"), []byte(cg), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cmdline"), []byte(strings.ReplaceAll(cmdline, " ", "\x00")+"\x00"), 0o644))
}

// writeDiskstats writes a fake /proc/diskstats with one whole disk and its
// partition (which must not be counted), given the whole disk's cumulative
// counters.
func writeDiskstats(t *testing.T, root string, d diskIO) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(root, "diskstats"), []byte(
		" 259       0 nvme0n1 "+u(d.readOps)+" 0 "+u(d.readBytes/512)+" 0 "+u(d.writeOps)+" 0 "+u(d.writeBytes/512)+" 0 0 0 0\n"+
			" 259       1 nvme0n1p1 999 0 999999 0 999 0 999999 0 0 0 0\n"), 0o644))
}

// writeCgroupV2 writes a container's io.stat in the cgroup v2 + systemd
// driver layout, split over two devices so the sum is exercised.
func writeCgroupV2(t *testing.T, cgroupRoot, id string, d diskIO) {
	t.Helper()
	dir := filepath.Join(cgroupRoot, "system.slice", "docker-"+id+".scope")
	require.NoError(t, os.MkdirAll(dir, 0o755))
	half := diskIO{d.readBytes / 2, d.writeBytes / 2, d.readOps / 2, d.writeOps / 2}
	rest := d.minus(half)
	line := func(dev string, x diskIO) string {
		return dev + " rbytes=" + u(x.readBytes) + " wbytes=" + u(x.writeBytes) + " rios=" + u(x.readOps) + " wios=" + u(x.writeOps) + " dbytes=0 dios=0\n"
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "io.stat"), []byte(line("259:0", half)+line("7:3", rest)), 0o644))
}

func u(v uint64) string { return strconv.FormatUint(v, 10) }

func parseCSV(t *testing.T, mem *export.Memory, key string) [][]string {
	t.Helper()
	b, err := mem.Get(context.Background(), key)
	require.NoError(t, err, key)
	rows, err := csv.NewReader(strings.NewReader(string(b))).ReadAll()
	require.NoError(t, err)
	return rows
}

func col(header []string, name string) int {
	for i, h := range header {
		if h == name {
			return i
		}
	}
	return -1
}

func TestSamplerProducesTimeseries(t *testing.T) {
	root := t.TempDir()
	mem := &export.Memory{}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cfg := config.MetricsConfig{Interval: config.Duration(5 * time.Second), MinCPUPercent: 0.5, MinRSSBytes: 16 << 20}
	s := &sampler{
		cfg: cfg, procRoot: root, exporter: mem,
		keyFn: func(k string) string { return "runs/r1/" + k },
		now:   func() time.Time { return now },
		containerNames: func(context.Context) map[string]string {
			return map[string]string{containerA: "bench-hatchet-postgres-1"}
		},
		system: newCSVBuffer(systemHeader), groups: newCSVBuffer(groupsHeader), procs: newCSVBuffer(processesHeader), containers: newCSVBuffer(containersHeader),
	}

	// t0: baseline; t0+5s: 2 cpus * 5s = 1000 jiffies elapsed, 400 busy;
	// postgres used 200 (= 20% of one core... 200/1000*2*100 = 40%),
	// hatchet-lite 100 (20%), postgres wrote 5 MiB
	writeProc(t, root, 10000, 1000, 1000, 1000, 1<<20)
	s.setStep("run/bench")
	s.sample(context.Background())
	now = now.Add(5 * time.Second)
	writeProc(t, root, 11000, 1400, 1200, 1100, 6<<20)
	s.sample(context.Background())
	s.flush(context.Background())

	sys := parseCSV(t, mem, "runs/r1/"+MetricsSystemKey)
	require.Len(t, sys, 2)
	h := sys[0]
	assert.Equal(t, "2026-01-01T00:00:05Z", sys[1][col(h, "ts")])
	assert.Equal(t, "run/bench", sys[1][col(h, "step")])
	assert.Equal(t, "80.0", sys[1][col(h, "cpu_pct")], "400 of 1000 jiffies on 2 cpus = 80% of one core")
	assert.Equal(t, "2", sys[1][col(h, "ncpu")])
	assert.Equal(t, "8192000000", sys[1][col(h, "mem_used_bytes")])
	assert.Equal(t, "4", sys[1][col(h, "procs")])
	assert.Equal(t, "10485760", sys[1][col(h, "net_rx_bytes_s")], "(6-1 MiB)*10 / 5s")

	groups := parseCSV(t, mem, "runs/r1/"+MetricsGroupsKey)
	h = groups[0]
	byGroup := map[string][]string{}
	for _, row := range groups[1:] {
		byGroup[row[col(h, "group")]] = row
	}
	pg := byGroup["bench-hatchet-postgres-1/postgres"]
	require.NotNil(t, pg, "container name resolved; both backends in one group: %v", byGroup)
	assert.Equal(t, "2", pg[col(h, "procs")])
	assert.Equal(t, "50.0", pg[col(h, "cpu_pct")], "200 + 50 jiffies of 1000 on 2 cpus")
	assert.Equal(t, "1048576", pg[col(h, "write_bytes_s")], "5 MiB over 5s")
	hl := byGroup["host/hatchet-lite"]
	require.NotNil(t, hl)
	assert.Equal(t, "20.0", hl[col(h, "cpu_pct")])
	assert.Equal(t, "1", hl[col(h, "procs")])
	assert.NotNil(t, byGroup["host/sleep"], "idle processes still appear in groups")

	procs := parseCSV(t, mem, "runs/r1/"+MetricsProcessesKey)
	h = procs[0]
	var pids []string
	for _, row := range procs[1:] {
		pids = append(pids, row[col(h, "pid")])
	}
	assert.ElementsMatch(t, []string{"100", "101", "200"}, pids, "the idle 40 KiB sleep is filtered out of the per-process file")
	for _, row := range procs[1:] {
		if row[col(h, "pid")] == "200" {
			assert.Equal(t, "/hatchet-lite --config /config", row[col(h, "cmdline")])
			assert.Equal(t, "host", row[col(h, "container")])
		}
	}

	assert.Equal(t, 1, s.summary().Samples)
}

func TestNewContainersAreNamedPromptly(t *testing.T) {
	root := t.TempDir()
	mem := &export.Memory{}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	lookups := 0
	known := map[string]string{}
	s := &sampler{
		cfg:      config.MetricsConfig{Interval: config.Duration(5 * time.Second), MinCPUPercent: 0.5, MinRSSBytes: 16 << 20},
		procRoot: root, exporter: mem, keyFn: func(k string) string { return k },
		now: func() time.Time { return now },
		containerNames: func(context.Context) map[string]string {
			lookups++
			out := map[string]string{}
			for k, v := range known {
				out[k] = v
			}
			return out
		},
		system: newCSVBuffer(systemHeader), groups: newCSVBuffer(groupsHeader), procs: newCSVBuffer(processesHeader), containers: newCSVBuffer(containersHeader),
	}
	writeProc(t, root, 10000, 1000, 1000, 1000, 0)
	s.sample(context.Background()) // first lookup: the container is not known to docker yet
	require.Equal(t, 1, lookups)

	known[containerA] = "bench-hatchet-postgres-1"
	now = now.Add(5 * time.Second)
	writeProc(t, root, 11000, 1100, 1100, 1100, 0)
	s.sample(context.Background())
	assert.Equal(t, 1, lookups, "an unknown id does not trigger a lookup within 10s of the last one")

	now = now.Add(5 * time.Second)
	writeProc(t, root, 12000, 1200, 1200, 1200, 0)
	s.sample(context.Background())
	assert.Equal(t, 2, lookups, "but it does after 10s, well before the minute")
	s.flush(context.Background())
	groups := parseCSV(t, mem, MetricsGroupsKey)
	h := groups[0]
	var names []string
	for _, row := range groups[1:] {
		if row[col(h, "comm")] == "postgres" {
			names = append(names, row[col(h, "container")])
		}
	}
	assert.Equal(t, []string{"abababababab", "bench-hatchet-postgres-1"}, names, "id until docker knows the name, then the name")
}

func TestParseProcStatWithAwkwardComm(t *testing.T) {
	p, ok := parseProcStat("42 (my (odd) name) S 1 42 42 0 -1 4194304 0 0 0 0 30 12 0 0 20 0 1 0 5 1000 20\n")
	require.True(t, ok)
	assert.Equal(t, "my (odd) name", p.comm)
	assert.Equal(t, 1, p.ppid)
	assert.Equal(t, uint64(42), p.jiffies)
}

func TestParseDiskstatsSkipsPartitions(t *testing.T) {
	// the EBS root (nvme0n1) and its partition, an instance-store NVMe
	// (nvme1n1), a sd disk and its partition, loop devices and ram disks
	d := parseDiskstats(
		" 259 0 nvme0n1 3 0 100 0 4 0 200 0 0 0 0\n" +
			" 259 1 nvme0n1p1 999 0 999 0 999 0 999 0 0 0 0\n" +
			" 259 2 nvme1n1 5 0 1000 0 6 0 2000 0 0 0 0\n" +
			" 8 0 sda 1 0 10 0 2 0 20 0 0 0 0\n" +
			" 8 1 sda1 999 0 999 0 999 0 999 0 0 0 0\n" +
			" 7 0 loop0 999 0 999 0 999 0 999 0 0 0 0\n" +
			" 1 0 ram0 999 0 999 0 999 0 999 0 0 0 0\n")
	assert.Equal(t, uint64(1110*512), d.readBytes)
	assert.Equal(t, uint64(2220*512), d.writeBytes)
	assert.Equal(t, uint64(9), d.readOps)
	assert.Equal(t, uint64(12), d.writeOps)
}

const containerB = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"

func TestSamplerContainerBlockIO(t *testing.T) {
	root := t.TempDir()
	cgroupRoot := t.TempDir()
	mem := &export.Memory{}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s := &sampler{
		cfg:      config.MetricsConfig{Interval: config.Duration(5 * time.Second), MinCPUPercent: 0.5, MinRSSBytes: 16 << 20},
		procRoot: root, cgroupRoot: cgroupRoot, exporter: mem, keyFn: func(k string) string { return k },
		now: func() time.Time { return now },
		containerNames: func(context.Context) map[string]string {
			return map[string]string{containerA: "bench-postgres-1", containerB: "bench-hatchet-1"}
		},
		system: newCSVBuffer(systemHeader), groups: newCSVBuffer(groupsHeader), procs: newCSVBuffer(processesHeader), containers: newCSVBuffer(containersHeader),
	}
	kb := func(n uint64) uint64 { return n * 1024 }

	// t0: only container A runs; the machine has done 10 MiB of reads
	writeProc(t, root, 10000, 1000, 1000, 1000, 0)
	writeDiskstats(t, root, diskIO{kb(10240), kb(20480), 1000, 2000})
	writeCgroupV2(t, cgroupRoot, containerA, diskIO{kb(1000), kb(2000), 100, 200})
	s.setStep("run/bench")
	s.sample(context.Background())

	// t0+5s: A read 5000 KiB and wrote 10000 KiB in 50/100 ops; B started
	// (no previous reading: its counters began at zero) and wrote 2500 KiB
	// in 25 ops; the machine did 10000 KiB / 15000 KiB in 100 / 150 ops
	now = now.Add(5 * time.Second)
	writeProc(t, root, 11000, 1400, 1200, 1100, 0)
	writeProcEntry(t, root, 400, "hatchet-lite", 100, 50000, containerB, 0, "/hatchet-lite")
	writeDiskstats(t, root, diskIO{kb(20240), kb(35480), 1100, 2150})
	writeCgroupV2(t, cgroupRoot, containerA, diskIO{kb(6000), kb(12000), 150, 300})
	writeCgroupV2(t, cgroupRoot, containerB, diskIO{0, kb(2500), 0, 25})
	s.sample(context.Background())

	// t0+10s: A's cgroup was recreated (docker restart: counters reset)
	// and the containers report more than the machine's whole disks did,
	// so the host row is clamped at zero rather than negative
	now = now.Add(5 * time.Second)
	writeProc(t, root, 12000, 1800, 1400, 1200, 0)
	writeProcEntry(t, root, 400, "hatchet-lite", 200, 50000, containerB, 0, "/hatchet-lite")
	writeDiskstats(t, root, diskIO{kb(20240), kb(36480), 1100, 2160})
	writeCgroupV2(t, cgroupRoot, containerA, diskIO{0, kb(500), 0, 5})
	writeCgroupV2(t, cgroupRoot, containerB, diskIO{0, kb(5000), 0, 50})
	s.sample(context.Background())
	s.flush(context.Background())

	rows := parseCSV(t, mem, MetricsContainersKey)
	require.Equal(t, containersHeader, rows[0])
	require.Len(t, rows, 1+3+3, "the first sample is the baseline; then A + B + host twice")
	type key struct{ ts, container string }
	byKey := map[key][]string{}
	for _, r := range rows[1:] {
		assert.Equal(t, "run/bench", r[1])
		byKey[key{r[0], r[2]}] = r[3:]
	}
	rates := func(ts, container string) []string {
		r, ok := byKey[key{ts, container}]
		require.True(t, ok, "no row for %s at %s: %v", container, ts, byKey)
		return r
	}
	t1, t2 := "2026-01-01T00:00:05Z", "2026-01-01T00:00:10Z"
	assert.Equal(t, []string{u(kb(1000)), u(kb(2000)), "10.0", "20.0"}, rates(t1, "bench-postgres-1"), "5000 KiB / 5s, 50 ops / 5s")
	assert.Equal(t, []string{"0", u(kb(500)), "0.0", "5.0"}, rates(t1, "bench-hatchet-1"), "a new container counts from zero")
	assert.Equal(t, []string{u(kb(1000)), u(kb(500)), "10.0", "5.0"}, rates(t1, "host"), "machine minus containers: 10000-5000-0 KiB, 15000-10000-2500 KiB, 100-50-0, 150-100-25")
	assert.Equal(t, []string{"0", u(kb(100)), "0.0", "1.0"}, rates(t2, "bench-postgres-1"), "reset counters: the delta from zero, not a huge negative")
	assert.Equal(t, []string{"0", u(kb(500)), "0.0", "5.0"}, rates(t2, "bench-hatchet-1"))
	assert.Equal(t, []string{"0", "0", "0.0", "0.0"}, rates(t2, "host"), "1000 KiB of machine writes under 3000 KiB of container writes: clamped")
	// rows of one sample are contiguous, containers by name then host
	assert.Equal(t, "bench-hatchet-1", rows[1][2])
	assert.Equal(t, "bench-postgres-1", rows[2][2])
	assert.Equal(t, "host", rows[3][2])

	// the whole-machine disk rates in system.csv come from the same deltas
	sys := parseCSV(t, mem, MetricsSystemKey)
	h := sys[0]
	assert.Equal(t, u(kb(2000)), sys[1][col(h, "disk_read_bytes_s")])
	assert.Equal(t, u(kb(3000)), sys[1][col(h, "disk_write_bytes_s")])
	assert.Equal(t, []string{MetricsSystemKey, MetricsGroupsKey, MetricsProcessesKey, MetricsContainersKey}, s.summary().Files)
}

func TestSamplerSkipsContainersWithoutCgroup(t *testing.T) {
	root := t.TempDir()
	mem := &export.Memory{}
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var logged []string
	s := &sampler{
		cfg: config.MetricsConfig{Interval: config.Duration(5 * time.Second)}, procRoot: root,
		cgroupRoot: filepath.Join(t.TempDir(), "missing"), exporter: mem, keyFn: func(k string) string { return k },
		now:            func() time.Time { return now },
		log:            func(msg string, _ ...any) { logged = append(logged, msg) },
		containerNames: func(context.Context) map[string]string { return map[string]string{} },
		system:         newCSVBuffer(systemHeader), groups: newCSVBuffer(groupsHeader), procs: newCSVBuffer(processesHeader), containers: newCSVBuffer(containersHeader),
	}
	writeProc(t, root, 10000, 1000, 1000, 1000, 0)
	s.sample(context.Background())
	now = now.Add(5 * time.Second)
	writeProc(t, root, 11000, 1100, 1100, 1100, 1<<20)
	s.sample(context.Background())
	s.flush(context.Background())

	rows := parseCSV(t, mem, MetricsContainersKey)
	require.Len(t, rows, 2, "only the host row: the container's cgroup is unreadable")
	assert.Equal(t, "host", rows[1][2])
	assert.Equal(t, f0(float64(4<<20)/5), rows[1][4], "the host row is then the whole machine: 4 MiB of writes over 5s")
	assert.Equal(t, []string{"container cgroup io stats not readable, left out of containers.csv"}, logged, "warned once, not per sample")
}

func TestReadContainerIOLayouts(t *testing.T) {
	id := containerA
	v2 := "259:0 rbytes=1000 wbytes=2000 rios=10 wios=20 dbytes=0 dios=0\n7:3 rbytes=1 wbytes=2 rios=3 wios=4 dbytes=0 dios=0\n"
	v1Bytes := "259:0 Read 1000\n259:0 Write 2000\n259:0 Sync 3000\n259:0 Async 0\n259:0 Discard 0\n259:0 Total 3000\n8:0 Read 1\n8:0 Write 2\nTotal 3003\n"
	v1Ops := "259:0 Read 10\n259:0 Write 20\n259:0 Sync 30\n259:0 Async 0\n259:0 Discard 0\n259:0 Total 30\n8:0 Read 3\n8:0 Write 4\nTotal 37\n"
	want := diskIO{1001, 2002, 13, 24}
	write := func(root, dir, name, body string) {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(root, dir, name), []byte(body), 0o644))
	}

	t.Run("v2 systemd", func(t *testing.T) {
		root := t.TempDir()
		write(root, "system.slice/docker-"+id+".scope", "io.stat", v2)
		d, ok := readContainerIO(root, id)
		require.True(t, ok)
		assert.Equal(t, want, d)
	})
	t.Run("v2 cgroupfs", func(t *testing.T) {
		root := t.TempDir()
		write(root, "docker/"+id, "io.stat", v2)
		d, ok := readContainerIO(root, id)
		require.True(t, ok)
		assert.Equal(t, want, d)
	})
	t.Run("v1 cgroupfs", func(t *testing.T) {
		root := t.TempDir()
		write(root, "blkio/docker/"+id, "blkio.throttle.io_service_bytes", v1Bytes)
		write(root, "blkio/docker/"+id, "blkio.throttle.io_serviced", v1Ops)
		d, ok := readContainerIO(root, id)
		require.True(t, ok)
		assert.Equal(t, want, d)
	})
	t.Run("v1 systemd", func(t *testing.T) {
		root := t.TempDir()
		write(root, "blkio/system.slice/docker-"+id+".scope", "blkio.throttle.io_service_bytes", v1Bytes)
		d, ok := readContainerIO(root, id)
		require.True(t, ok)
		assert.Equal(t, diskIO{1001, 2002, 0, 0}, d, "no io_serviced file: bytes only")
	})
	t.Run("v2 wins over v1", func(t *testing.T) {
		root := t.TempDir()
		write(root, "system.slice/docker-"+id+".scope", "io.stat", "259:0 rbytes=5 wbytes=6 rios=7 wios=8\n")
		write(root, "blkio/docker/"+id, "blkio.throttle.io_service_bytes", v1Bytes)
		d, ok := readContainerIO(root, id)
		require.True(t, ok)
		assert.Equal(t, diskIO{5, 6, 7, 8}, d)
	})
	t.Run("empty io.stat", func(t *testing.T) {
		root := t.TempDir()
		write(root, "docker/"+id, "io.stat", "")
		d, ok := readContainerIO(root, id)
		require.True(t, ok, "a container that did no I/O yet still has an (empty) io.stat")
		assert.Equal(t, diskIO{}, d)
	})
	t.Run("none", func(t *testing.T) {
		_, ok := readContainerIO(t.TempDir(), id)
		assert.False(t, ok)
	})
}

func TestAgentRecordsMetricsSummary(t *testing.T) {
	plan := testPlan(t)
	plan.Config.Runner.Bootstrap = nil
	plan.Config.Steps = []config.Step{{Name: "quick", Run: "true"}}
	plan.Config.Artifacts = nil
	plan.Config.Metrics = config.MetricsConfig{Interval: config.Duration(time.Second), FlushInterval: config.Duration(time.Hour), MinCPUPercent: 0.5, MinRSSBytes: 16 << 20}
	a, mem := newAgent(t, plan)
	root := t.TempDir()
	writeProc(t, root, 1000, 100, 10, 10, 0)
	a.ProcRoot = root

	m, err := a.Run(context.Background())
	require.NoError(t, err)
	require.NotNil(t, m.Metrics)
	assert.True(t, m.Metrics.Enabled)
	assert.Equal(t, []string{MetricsSystemKey, MetricsGroupsKey, MetricsProcessesKey, MetricsContainersKey}, m.Metrics.Files)
	_, err = mem.Get(context.Background(), plan.Prefix+"/"+MetricsContainersKey)
	require.NoError(t, err, "containers.csv is exported with the other three: %v", mem.Keys())
	_, err = mem.Get(context.Background(), plan.Prefix+"/"+MetricsSystemKey)
	require.NoError(t, err, "the CSVs are exported at the end even for a short run: %v", mem.Keys())

	plan.Config.Metrics.Disabled = true
	a, _ = newAgent(t, plan)
	a.ProcRoot = root
	m, err = a.Run(context.Background())
	require.NoError(t, err)
	assert.False(t, m.Metrics.Enabled)
	assert.Contains(t, m.Metrics.Reason, "disabled")
}
