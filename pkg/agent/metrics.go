package agent

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/hatchet-dev/machine-runner-workflow/pkg/config"
	"github.com/hatchet-dev/machine-runner-workflow/pkg/export"
)

// Metrics CSV keys, relative to the run prefix.
const (
	MetricsSystemKey     = "metrics/system.csv"
	MetricsGroupsKey     = "metrics/groups.csv"
	MetricsProcessesKey  = "metrics/processes.csv"
	MetricsContainersKey = "metrics/containers.csv"
)

// DefaultCgroupRoot is where the cgroup filesystem is mounted.
const DefaultCgroupRoot = "/sys/fs/cgroup"

// CSV headers. Rates are per second over the sampling interval; cpu_pct is
// percent of one core (so a 4-core box tops out at 400 across groups).
//
// The read_bytes_s / write_bytes_s of groups and processes come from
// /proc/<pid>/io and count page dirtying (re-dirtying the same page counts
// again, cancelled writes are included), not block I/O; containers.csv,
// from the cgroup block I/O controller, is the accurate per-container file.
var (
	systemHeader     = []string{"ts", "step", "cpu_pct", "cpu_user_pct", "cpu_system_pct", "cpu_iowait_pct", "ncpu", "mem_used_bytes", "mem_total_bytes", "disk_read_bytes_s", "disk_write_bytes_s", "net_rx_bytes_s", "net_tx_bytes_s", "procs"}
	groupsHeader     = []string{"ts", "step", "group", "container", "comm", "procs", "cpu_pct", "rss_bytes", "read_bytes_s", "write_bytes_s"}
	processesHeader  = []string{"ts", "step", "pid", "ppid", "container", "comm", "cpu_pct", "rss_bytes", "read_bytes_s", "write_bytes_s", "cmdline"}
	containersHeader = []string{"ts", "step", "container", "read_bytes_s", "write_bytes_s", "read_ops_s", "write_ops_s"}
)

// sampler reads /proc at a fixed interval and accumulates CSV timeseries of
// per-process, per-group, per-container and system utilization. A group is
// a container (or "host") plus a process name, which is the level a
// benchmark report cares about: all of a Postgres container's backends as
// one line. Per-container block I/O comes from the cgroup filesystem.
type sampler struct {
	cfg      config.MetricsConfig
	procRoot string
	// cgroupRoot is the cgroup filesystem mount, DefaultCgroupRoot unless a
	// test points it at a fake tree.
	cgroupRoot string
	exporter   export.Exporter
	keyFn      func(string) string
	now        func() time.Time
	// containerNames resolves a container id to a name; nil uses docker.
	containerNames func(ctx context.Context) map[string]string
	log            func(msg string, args ...any)

	mu         sync.Mutex
	step       string
	samples    int
	system     *csvBuffer
	groups     *csvBuffer
	procs      *csvBuffer
	containers *csvBuffer

	prev        *snapshot
	names       map[string]string
	namesAt     time.Time
	lastFlushed time.Time
	// noCgroup are the container ids whose cgroup could not be read, so the
	// warning is logged once per container.
	noCgroup map[string]bool
}

type csvBuffer struct {
	buf bytes.Buffer
	w   *csv.Writer
}

// newCSVBuffer returns a pointer on purpose: the writer refers to buf, so
// the struct must never be copied.
func newCSVBuffer(header []string) *csvBuffer {
	b := &csvBuffer{}
	b.w = csv.NewWriter(&b.buf)
	_ = b.w.Write(header)
	b.w.Flush()
	return b
}

func (b *csvBuffer) write(row []string) {
	_ = b.w.Write(row)
	b.w.Flush()
}

func (b *csvBuffer) bytes() []byte { return b.buf.Bytes() }

// snapshot is one reading of /proc.
type snapshot struct {
	at        time.Time
	cpuTotal  uint64 // all jiffies
	cpuUser   uint64
	cpuSystem uint64
	cpuIdle   uint64
	cpuIowait uint64
	ncpu      int
	memTotal  int64
	memAvail  int64
	disk      diskIO // whole-machine block I/O over whole disks
	netRx     uint64
	netTx     uint64
	procs     map[int]procSample
	// containers is the block I/O of each running container's cgroup, by
	// container id; containers whose cgroup could not be read are absent.
	containers map[string]diskIO
}

// diskIO is a set of cumulative block I/O counters, from /proc/diskstats
// for the machine or from a cgroup's io.stat for a container.
type diskIO struct {
	readBytes, writeBytes uint64
	readOps, writeOps     uint64
}

// since returns the counter deltas d - p. A counter that went backwards was
// reset (a restarted container gets a fresh cgroup), and then counts from
// zero: the current value is the I/O since the reset.
func (d diskIO) since(p diskIO) diskIO {
	return diskIO{
		readBytes:  counterDelta(d.readBytes, p.readBytes),
		writeBytes: counterDelta(d.writeBytes, p.writeBytes),
		readOps:    counterDelta(d.readOps, p.readOps),
		writeOps:   counterDelta(d.writeOps, p.writeOps),
	}
}

// minus returns d - o with every value clamped at zero.
func (d diskIO) minus(o diskIO) diskIO {
	return diskIO{
		readBytes:  clampSub(d.readBytes, o.readBytes),
		writeBytes: clampSub(d.writeBytes, o.writeBytes),
		readOps:    clampSub(d.readOps, o.readOps),
		writeOps:   clampSub(d.writeOps, o.writeOps),
	}
}

func (d diskIO) add(o diskIO) diskIO {
	return diskIO{d.readBytes + o.readBytes, d.writeBytes + o.writeBytes, d.readOps + o.readOps, d.writeOps + o.writeOps}
}

func counterDelta(cur, prev uint64) uint64 {
	if cur < prev {
		return cur
	}
	return cur - prev
}

func clampSub(a, b uint64) uint64 {
	if a < b {
		return 0
	}
	return a - b
}

type procSample struct {
	pid, ppid   int
	comm        string
	cmdline     string
	container   string // container id, "" for host processes
	jiffies     uint64
	rss         int64
	readBytes   uint64
	writeBytes  uint64
	hasIOCounts bool
}

// newSampler returns a sampler, or nil with a reason when sampling cannot
// run here.
func newSampler(cfg config.MetricsConfig, exporter export.Exporter, keyFn func(string) string, log func(string, ...any)) (*sampler, string) {
	if cfg.Disabled {
		return nil, "disabled by the run config"
	}
	if runtime.GOOS != "linux" {
		return nil, "only supported on linux (/proc)"
	}
	if _, err := os.Stat("/proc/stat"); err != nil {
		return nil, "/proc is not readable"
	}
	return &sampler{
		cfg:        cfg,
		procRoot:   "/proc",
		cgroupRoot: DefaultCgroupRoot,
		exporter:   exporter,
		keyFn:      keyFn,
		now:        time.Now,
		log:        log,
		system:     newCSVBuffer(systemHeader),
		groups:     newCSVBuffer(groupsHeader),
		procs:      newCSVBuffer(processesHeader),
		containers: newCSVBuffer(containersHeader),
	}, ""
}

// setStep records the step in progress; every sample carries it so plots
// can mark phase boundaries.
func (s *sampler) setStep(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.step = name
}

func (s *sampler) currentStep() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.step
}

// run samples until ctx ends, flushing the CSVs every FlushInterval, then
// flushes one last time. It never fails the run.
func (s *sampler) run(ctx context.Context) MetricsSummary {
	interval := s.cfg.Interval.Duration()
	if interval < time.Second {
		interval = 5 * time.Second
	}
	flushEvery := s.cfg.FlushInterval.Duration()
	if flushEvery <= 0 {
		flushEvery = time.Minute
	}

	s.sample(ctx) // baseline for the first deltas
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			s.flush(flushCtx)
			cancel()
			return s.summary()
		case <-ticker.C:
			s.sample(ctx)
			if s.now().Sub(s.lastFlushed) >= flushEvery {
				flushCtx, cancel := context.WithTimeout(ctx, flushEvery)
				s.flush(flushCtx)
				cancel()
			}
		}
	}
}

func (s *sampler) summary() MetricsSummary {
	s.mu.Lock()
	defer s.mu.Unlock()
	return MetricsSummary{
		Enabled:  true,
		Interval: s.cfg.Interval.Duration().String(),
		Samples:  s.samples,
		Files:    []string{MetricsSystemKey, MetricsGroupsKey, MetricsProcessesKey, MetricsContainersKey},
	}
}

func (s *sampler) flush(ctx context.Context) {
	s.mu.Lock()
	files := map[string][]byte{
		MetricsSystemKey:     append([]byte(nil), s.system.bytes()...),
		MetricsGroupsKey:     append([]byte(nil), s.groups.bytes()...),
		MetricsProcessesKey:  append([]byte(nil), s.procs.bytes()...),
		MetricsContainersKey: append([]byte(nil), s.containers.bytes()...),
	}
	s.lastFlushed = s.now()
	s.mu.Unlock()
	for key, b := range files {
		if err := s.exporter.Put(ctx, s.keyFn(key), bytes.NewReader(b), "text/csv"); err != nil && s.log != nil {
			s.log("exporting metrics failed", "key", key, "error", err)
		}
	}
}

// sample reads /proc and, when there is a previous reading, appends one row
// per CSV.
func (s *sampler) sample(ctx context.Context) {
	cur, err := readSnapshot(s.procRoot, s.cgroupRoot, s.now())
	if err != nil {
		if s.log != nil {
			s.log("sampling /proc failed", "error", err)
		}
		return
	}
	// containers that appeared since the last docker ps would be reported
	// by id until the next minute; look them up now (at most every 10s)
	s.mu.Lock()
	unknown := false
	for _, p := range cur.procs {
		if p.container == "" {
			continue
		}
		if _, ok := s.names[p.container]; !ok {
			unknown = true
		}
		if _, ok := cur.containers[p.container]; !ok && !s.noCgroup[p.container] {
			if s.noCgroup == nil {
				s.noCgroup = map[string]bool{}
			}
			s.noCgroup[p.container] = true
			if s.log != nil {
				s.log("container cgroup io stats not readable, left out of containers.csv", "container", p.container, "cgroupRoot", s.cgroupRoot)
			}
		}
	}
	s.mu.Unlock()
	s.refreshContainerNames(ctx, unknown)

	s.mu.Lock()
	defer s.mu.Unlock()
	prev := s.prev
	s.prev = cur
	if prev == nil {
		return
	}
	s.appendRows(prev, cur)
	s.samples++
}

func (s *sampler) appendRows(prev, cur *snapshot) {
	ts := cur.at.UTC().Format(time.RFC3339)
	secs := cur.at.Sub(prev.at).Seconds()
	if secs <= 0 {
		return
	}
	totalJiffies := float64(cur.cpuTotal - prev.cpuTotal)
	if totalJiffies <= 0 {
		return
	}
	ncpu := float64(cur.ncpu)
	pct := func(d uint64) float64 { return float64(d) / totalJiffies * ncpu * 100 }

	busy := cur.cpuTotal - prev.cpuTotal - (cur.idleJiffies() - prev.idleJiffies())
	s.system.write([]string{
		ts, s.step,
		f1(pct(busy)), f1(pct(cur.cpuUser - prev.cpuUser)), f1(pct(cur.cpuSystem - prev.cpuSystem)), f1(pct(cur.cpuIowait - prev.cpuIowait)),
		strconv.Itoa(cur.ncpu),
		strconv.FormatInt(cur.memTotal-cur.memAvail, 10), strconv.FormatInt(cur.memTotal, 10),
		f0(float64(cur.disk.readBytes-prev.disk.readBytes) / secs), f0(float64(cur.disk.writeBytes-prev.disk.writeBytes) / secs),
		f0(float64(cur.netRx-prev.netRx) / secs), f0(float64(cur.netTx-prev.netTx) / secs),
		strconv.Itoa(len(cur.procs)),
	})
	s.appendContainerRows(prev, cur, ts, secs)

	type agg struct {
		container, comm string
		procs           int
		cpu             float64
		rss             int64
		read, write     float64
	}
	groups := map[string]*agg{}
	pids := make([]int, 0, len(cur.procs))
	for pid := range cur.procs {
		pids = append(pids, pid)
	}
	sort.Ints(pids)
	for _, pid := range pids {
		p := cur.procs[pid]
		var cpu, read, write float64
		if q, ok := prev.procs[pid]; ok && q.jiffies <= p.jiffies {
			cpu = pct(p.jiffies - q.jiffies)
			if p.hasIOCounts && q.hasIOCounts && q.readBytes <= p.readBytes && q.writeBytes <= p.writeBytes {
				read = float64(p.readBytes-q.readBytes) / secs
				write = float64(p.writeBytes-q.writeBytes) / secs
			}
		}
		container := s.containerName(p.container)
		key := container + "/" + p.comm
		g := groups[key]
		if g == nil {
			g = &agg{container: container, comm: p.comm}
			groups[key] = g
		}
		g.procs++
		g.cpu += cpu
		g.rss += p.rss
		g.read += read
		g.write += write

		if cpu >= s.cfg.MinCPUPercent || p.rss >= s.cfg.MinRSSBytes {
			s.procs.write([]string{
				ts, s.step, strconv.Itoa(p.pid), strconv.Itoa(p.ppid), container, p.comm,
				f1(cpu), strconv.FormatInt(p.rss, 10), f0(read), f0(write), RedactCommandLine(p.cmdline),
			})
		}
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		g := groups[k]
		s.groups.write([]string{
			ts, s.step, k, g.container, g.comm, strconv.Itoa(g.procs),
			f1(g.cpu), strconv.FormatInt(g.rss, 10), f0(g.read), f0(g.write),
		})
	}
}

// appendContainerRows writes one containers.csv row per running container
// whose cgroup was read, then a "host" row: the whole machine's diskstats
// minus the containers, clamped at zero, so the rows sum to the machine. A
// container without a previous reading is new: its counters started at zero
// when the cgroup was created, so the delta from zero is its I/O so far.
func (s *sampler) appendContainerRows(prev, cur *snapshot, ts string, secs float64) {
	ids := make([]string, 0, len(cur.containers))
	for id := range cur.containers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var sum diskIO
	rows := make([][]string, 0, len(ids)+1)
	for _, id := range ids {
		d := cur.containers[id].since(prev.containers[id])
		sum = sum.add(d)
		rows = append(rows, append([]string{ts, s.step, s.containerName(id)}, ioRates(d, secs)...))
	}
	host := cur.disk.since(prev.disk).minus(sum)
	rows = append(rows, append([]string{ts, s.step, "host"}, ioRates(host, secs)...))
	// containers in name order, host last, so a sample's rows stay together
	sort.SliceStable(rows[:len(rows)-1], func(i, j int) bool { return rows[i][2] < rows[j][2] })
	for _, r := range rows {
		s.containers.write(r)
	}
}

func ioRates(d diskIO, secs float64) []string {
	return []string{
		f0(float64(d.readBytes) / secs), f0(float64(d.writeBytes) / secs),
		f1(float64(d.readOps) / secs), f1(float64(d.writeOps) / secs),
	}
}

func f1(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }
func f0(v float64) string { return strconv.FormatFloat(v, 'f', 0, 64) }

// containerName maps a container id to its name ("host" for none).
func (s *sampler) containerName(id string) string {
	if id == "" {
		return "host"
	}
	if name, ok := s.names[id]; ok {
		return name
	}
	if len(id) > 12 {
		return id[:12]
	}
	return id
}

// refreshContainerNames asks docker for id -> name once a minute, or after
// 10s when an unknown container showed up. Without docker, ids stay ids.
func (s *sampler) refreshContainerNames(ctx context.Context, unknownSeen bool) {
	s.mu.Lock()
	age := s.now().Sub(s.namesAt)
	due := age >= time.Minute || (unknownSeen && age >= 10*time.Second)
	s.mu.Unlock()
	if !due {
		return
	}
	var names map[string]string
	if s.containerNames != nil {
		names = s.containerNames(ctx)
	} else {
		names = dockerContainerNames(ctx)
	}
	s.mu.Lock()
	s.namesAt = s.now()
	if names != nil {
		s.names = names
	}
	s.mu.Unlock()
}

func dockerContainerNames(ctx context.Context) map[string]string {
	if _, err := exec.LookPath("docker"); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "ps", "--no-trunc", "--format", "{{.ID}}\t{{.Names}}").Output()
	if err != nil {
		return nil
	}
	names := map[string]string{}
	for _, line := range strings.Split(string(out), "\n") {
		id, name, ok := strings.Cut(strings.TrimSpace(line), "\t")
		if ok && id != "" {
			names[id] = name
		}
	}
	return names
}

func (sn *snapshot) idleJiffies() uint64 { return sn.cpuIdle }

// readSnapshot reads one view of /proc rooted at root, and the block I/O of
// every container it finds processes of from the cgroup tree at cgroupRoot.
func readSnapshot(root, cgroupRoot string, at time.Time) (*snapshot, error) {
	sn := &snapshot{at: at, procs: map[int]procSample{}, containers: map[string]diskIO{}}

	stat, err := os.ReadFile(filepath.Join(root, "stat"))
	if err != nil {
		return nil, err
	}
	if err := parseCPUStat(string(stat), sn); err != nil {
		return nil, err
	}

	if b, err := os.ReadFile(filepath.Join(root, "meminfo")); err == nil {
		sn.memTotal, sn.memAvail = parseMeminfo(string(b))
	}
	if b, err := os.ReadFile(filepath.Join(root, "diskstats")); err == nil {
		sn.disk = parseDiskstats(string(b))
	}
	if b, err := os.ReadFile(filepath.Join(root, "net", "dev")); err == nil {
		sn.netRx, sn.netTx = parseNetDev(string(b))
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || !e.IsDir() {
			continue
		}
		p, ok := readProc(filepath.Join(root, e.Name()), pid)
		if ok {
			sn.procs[pid] = p
		}
	}
	for _, p := range sn.procs {
		if p.container == "" {
			continue
		}
		if _, done := sn.containers[p.container]; done {
			continue
		}
		if d, ok := readContainerIO(cgroupRoot, p.container); ok {
			sn.containers[p.container] = d
		}
	}
	return sn, nil
}

// containerCgroupPaths are the cgroup directories of a docker container, by
// id, in the order they are probed: cgroup v2 with the systemd cgroup driver
// (Ubuntu 24.04 with Docker's packages, what the EC2 runners use), cgroup v2
// with the cgroupfs driver, then the cgroup v1 blkio controller with either
// driver.
var containerCgroupPaths = []struct {
	dir string // relative to the cgroup root, %s is the container id
	v1  bool   // blkio.throttle.* files instead of io.stat
}{
	{dir: "system.slice/docker-%s.scope"},
	{dir: "docker/%s"},
	{dir: "blkio/docker/%s", v1: true},
	{dir: "blkio/system.slice/docker-%s.scope", v1: true},
}

// readContainerIO reads a container's cumulative block I/O from the first
// cgroup directory that has it. ok is false when none does.
func readContainerIO(cgroupRoot, id string) (diskIO, bool) {
	for _, c := range containerCgroupPaths {
		dir := filepath.Join(cgroupRoot, fmt.Sprintf(c.dir, id))
		if c.v1 {
			bytesFile, err := os.ReadFile(filepath.Join(dir, "blkio.throttle.io_service_bytes"))
			if err != nil {
				continue
			}
			opsFile, _ := os.ReadFile(filepath.Join(dir, "blkio.throttle.io_serviced"))
			return parseBlkioV1(string(bytesFile), string(opsFile)), true
		}
		b, err := os.ReadFile(filepath.Join(dir, "io.stat"))
		if err != nil {
			continue
		}
		return parseIOStat(string(b)), true
	}
	return diskIO{}, false
}

// parseIOStat sums a cgroup v2 io.stat over its devices. Each line is
// "MAJ:MIN rbytes=.. wbytes=.. rios=.. wios=.. dbytes=.. dios=..".
func parseIOStat(s string) diskIO {
	var d diskIO
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		for _, kv := range f[1:] {
			k, v, ok := strings.Cut(kv, "=")
			if !ok {
				continue
			}
			n, err := strconv.ParseUint(v, 10, 64)
			if err != nil {
				continue
			}
			switch k {
			case "rbytes":
				d.readBytes += n
			case "wbytes":
				d.writeBytes += n
			case "rios":
				d.readOps += n
			case "wios":
				d.writeOps += n
			}
		}
	}
	return d
}

// parseBlkioV1 sums the Read and Write lines of a cgroup v1
// blkio.throttle.io_service_bytes (bytes) and blkio.throttle.io_serviced
// (operations). Lines are "MAJ:MIN Read 1234"; the "Total" line is skipped.
func parseBlkioV1(bytesFile, opsFile string) diskIO {
	var d diskIO
	sum := func(s string, read, write *uint64) {
		for _, line := range strings.Split(s, "\n") {
			f := strings.Fields(line)
			if len(f) != 3 {
				continue
			}
			n, err := strconv.ParseUint(f[2], 10, 64)
			if err != nil {
				continue
			}
			switch f[1] {
			case "Read":
				*read += n
			case "Write":
				*write += n
			}
		}
	}
	sum(bytesFile, &d.readBytes, &d.writeBytes)
	sum(opsFile, &d.readOps, &d.writeOps)
	return d
}

// parseCPUStat reads the aggregate "cpu" line and counts "cpuN" lines.
func parseCPUStat(s string, sn *snapshot) error {
	for _, line := range strings.Split(s, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 || !strings.HasPrefix(fields[0], "cpu") {
			continue
		}
		if fields[0] != "cpu" {
			sn.ncpu++
			continue
		}
		vals := make([]uint64, 0, len(fields)-1)
		for _, f := range fields[1:] {
			v, err := strconv.ParseUint(f, 10, 64)
			if err != nil {
				return fmt.Errorf("parsing /proc/stat: %w", err)
			}
			vals = append(vals, v)
		}
		// user nice system idle iowait irq softirq steal guest guest_nice
		for i, v := range vals {
			if i < 8 { // guest time is already in user
				sn.cpuTotal += v
			}
		}
		sn.cpuUser = vals[0] + vals[1]
		sn.cpuSystem = vals[2]
		sn.cpuIdle = vals[3]
		if len(vals) > 4 {
			sn.cpuIowait = vals[4]
		}
	}
	if sn.ncpu == 0 {
		sn.ncpu = runtime.NumCPU()
	}
	return nil
}

func parseMeminfo(s string) (total, avail int64) {
	for _, line := range strings.Split(s, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		v, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "MemTotal:":
			total = v * 1024
		case "MemAvailable:":
			avail = v * 1024
		}
	}
	return total, avail
}

var wholeDisk = regexp.MustCompile(`^(nvme\d+n\d+|sd[a-z]+|xvd[a-z]+|vd[a-z]+)$`)

// parseDiskstats sums reads and writes completed and sectors read/written
// (always 512 bytes in diskstats) over whole disks: the EBS root volume and
// instance-store NVMe devices, not partitions, which would double count.
// Fields: major minor name reads-completed reads-merged sectors-read ms
// writes-completed writes-merged sectors-written ...
func parseDiskstats(s string) diskIO {
	var d diskIO
	for _, line := range strings.Split(s, "\n") {
		f := strings.Fields(line)
		if len(f) < 10 || !wholeDisk.MatchString(f[2]) {
			continue
		}
		rops, _ := strconv.ParseUint(f[3], 10, 64)
		r, _ := strconv.ParseUint(f[5], 10, 64)
		wops, _ := strconv.ParseUint(f[7], 10, 64)
		w, _ := strconv.ParseUint(f[9], 10, 64)
		d.readOps += rops
		d.readBytes += r * 512
		d.writeOps += wops
		d.writeBytes += w * 512
	}
	return d
}

// parseNetDev sums bytes over interfaces other than loopback.
func parseNetDev(s string) (rx, tx uint64) {
	for _, line := range strings.Split(s, "\n") {
		name, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		name = strings.TrimSpace(name)
		if name == "lo" || strings.HasPrefix(name, "veth") || strings.HasPrefix(name, "docker") || strings.HasPrefix(name, "br-") {
			continue
		}
		f := strings.Fields(rest)
		if len(f) < 9 {
			continue
		}
		r, _ := strconv.ParseUint(f[0], 10, 64)
		t, _ := strconv.ParseUint(f[8], 10, 64)
		rx += r
		tx += t
	}
	return rx, tx
}

var containerID = regexp.MustCompile(`([0-9a-f]{64})`)

// readProc reads one process. Processes that vanish mid-read are skipped.
func readProc(dir string, pid int) (procSample, bool) {
	stat, err := os.ReadFile(filepath.Join(dir, "stat"))
	if err != nil {
		return procSample{}, false
	}
	p, ok := parseProcStat(string(stat))
	if !ok {
		return procSample{}, false
	}
	p.pid = pid

	if b, err := os.ReadFile(filepath.Join(dir, "statm")); err == nil {
		f := strings.Fields(string(b))
		if len(f) > 1 {
			pages, _ := strconv.ParseInt(f[1], 10, 64)
			p.rss = pages * int64(os.Getpagesize())
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "io")); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			k, v, ok := strings.Cut(line, ":")
			if !ok {
				continue
			}
			n, _ := strconv.ParseUint(strings.TrimSpace(v), 10, 64)
			switch k {
			case "read_bytes":
				p.readBytes, p.hasIOCounts = n, true
			case "write_bytes":
				p.writeBytes, p.hasIOCounts = n, true
			}
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "cgroup")); err == nil {
		if m := containerID.FindString(string(b)); m != "" {
			p.container = m
		}
	}
	if b, err := os.ReadFile(filepath.Join(dir, "cmdline")); err == nil {
		cmd := strings.TrimRight(strings.ReplaceAll(string(b), "\x00", " "), " ")
		if len(cmd) > 200 {
			cmd = cmd[:200]
		}
		p.cmdline = cmd
	}
	return p, true
}

// parseProcStat parses /proc/<pid>/stat: "pid (comm) state ppid ... utime
// stime ...". comm may contain spaces and parentheses, hence the search for
// the last ')'.
func parseProcStat(s string) (procSample, bool) {
	open := strings.IndexByte(s, '(')
	closeIdx := strings.LastIndexByte(s, ')')
	if open < 0 || closeIdx < open {
		return procSample{}, false
	}
	p := procSample{comm: s[open+1 : closeIdx]}
	rest := strings.Fields(s[closeIdx+1:])
	// rest[0]=state rest[1]=ppid ... rest[11]=utime rest[12]=stime
	if len(rest) < 13 {
		return procSample{}, false
	}
	p.ppid, _ = strconv.Atoi(rest[1])
	utime, _ := strconv.ParseUint(rest[11], 10, 64)
	stime, _ := strconv.ParseUint(rest[12], 10, 64)
	p.jiffies = utime + stime
	return p, true
}

// secretArgRE matches "--password=x", "token x", "SECRET=x" style arguments
// and the like; secretURLRE matches the userinfo of a URL (user:pass@host).
var (
	secretArgRE = regexp.MustCompile(`(?i)((?:^|[\s=:])[A-Za-z0-9_.-]*(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|private[_-]?key|credential)[A-Za-z0-9_.-]*)([=:]|\s+)(\S+)`)
	secretURLRE = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+)(:[^/\s@]*)?@`)
)

// RedactCommandLine masks values that look like secrets in a process
// command line before it is exported: key=value arguments whose key names a
// password, token or key, and the user:password part of URLs.
func RedactCommandLine(s string) string {
	s = secretURLRE.ReplaceAllString(s, "${1}${2}:<redacted>@")
	return secretArgRE.ReplaceAllString(s, "${1}${2}<redacted>")
}
