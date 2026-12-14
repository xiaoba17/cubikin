package sandbox

// White-box observations used by the external lifecycle tests.
func (m *Manager) SetIDGeneratorForTest(newID func() (string, error)) { m.newID = newID }

func (m *Manager) EntryCountForTest() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries)
}

func (m *Manager) ActiveJobsForTest(id string) []<-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	var done []<-chan struct{}
	for _, j := range m.entries[id].jobs {
		done = append(done, j.done)
	}
	return done
}
