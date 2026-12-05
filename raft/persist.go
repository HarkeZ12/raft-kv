package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
)

// persistentState is what must survive a crash (Raft figure 2).
// Without it a restarted node could vote twice in the same term,
// or forget entries it already confirmed to the leader.
type persistentState struct {
	CurrentTerm int
	VotedFor    int
	Log         []LogEntry
}

// persist saves the state to disk and waits until it is really there (fsync),
// so it must be called before replying to any RPC that changed it.
// The file is written next to the old one and renamed over it, so a crash
// in the middle leaves either the old or the new version, never half of each.
// Caller holds n.mu.
func (n *Node) persist() {
	data, err := json.MarshalIndent(persistentState{
		CurrentTerm: n.currentTerm,
		VotedFor:    n.votedFor,
		Log:         n.log,
	}, "", "  ")
	if err != nil {
		panic(err)
	}
	tmp := n.storePath + ".tmp"
	if err := writeAndSync(tmp, data); err != nil {
		panic(fmt.Sprintf("cannot save raft state: %v", err))
	}
	if err := os.Rename(tmp, n.storePath); err != nil {
		panic(fmt.Sprintf("cannot save raft state: %v", err))
	}
}

func writeAndSync(path string, data []byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// load reads saved state, or starts fresh if there is none.
func (n *Node) load() error {
	data, err := os.ReadFile(n.storePath)
	if errors.Is(err, fs.ErrNotExist) {
		n.log = []LogEntry{{Term: 0}}
		return nil
	}
	if err != nil {
		return err
	}
	var st persistentState
	if err := json.Unmarshal(data, &st); err != nil {
		return fmt.Errorf("%s: %w", n.storePath, err)
	}
	if len(st.Log) == 0 {
		return fmt.Errorf("%s: log is missing its placeholder entry", n.storePath)
	}
	n.currentTerm, n.votedFor, n.log = st.CurrentTerm, st.VotedFor, st.Log
	return nil
}
