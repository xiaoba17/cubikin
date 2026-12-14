package sandbox

type Resources struct {
	CPU       int
	MemoryMiB int
}

func (r Resources) valid() bool { return r.CPU > 0 && r.MemoryMiB > 0 }

// All budget operations run under the manager lock together with the
// corresponding instance state transition.
type budget struct {
	available Resources
}

func (b *budget) reserve(r Resources) bool {
	if r.CPU > b.available.CPU || r.MemoryMiB > b.available.MemoryMiB {
		return false
	}
	b.available.CPU -= r.CPU
	b.available.MemoryMiB -= r.MemoryMiB
	return true
}

func (b *budget) release(r Resources) {
	b.available.CPU += r.CPU
	b.available.MemoryMiB += r.MemoryMiB
}
