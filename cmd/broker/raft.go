package main

import (
	"errors"
	"time"
	_ "unsafe" // for go:linkname
)

// The server waits 4 to 9 seconds without a leader before it holds an election,
// and has no option for it. Those times are for machines in a rack that almost
// never stop. Here a member is a page that somebody closes, and a person waits
// for the answer. These lines point at the variables of the server, whose code
// stays as it was published.
//
// The names are private to the server. When a version renames one, the variable
// here stops being the one of the server and reads zero: tuneRaft refuses to
// start and raft_test.go says what to do.

//go:linkname minElectionTimeout github.com/nats-io/nats-server/v2/server.minElectionTimeout
var minElectionTimeout time.Duration

//go:linkname maxElectionTimeout github.com/nats-io/nats-server/v2/server.maxElectionTimeout
var maxElectionTimeout time.Duration

//go:linkname hbInterval github.com/nats-io/nats-server/v2/server.hbInterval
var hbInterval time.Duration

//go:linkname lostQuorumInterval github.com/nats-io/nats-server/v2/server.lostQuorumInterval
var lostQuorumInterval time.Duration

//go:linkname lostQuorumCheck github.com/nats-io/nats-server/v2/server.lostQuorumCheck
var lostQuorumCheck time.Duration

// raftTimes are what decides how long a cluster goes without a leader.
type raftTimes struct {
	// A follower that hears nothing for a time between these two asks for votes.
	electionMin, electionMax time.Duration
	// heartbeat is how often a leader speaks. An election must fit several, or a slow network looks like a death.
	heartbeat time.Duration
	// A leader that did not hear from a majority for lostQuorum steps down, and looks at it every lostCheck.
	lostQuorum, lostCheck time.Duration
}

var (
	serverTimes = raftTimes{4 * time.Second, 9 * time.Second, time.Second, 10 * time.Second, 10 * time.Second}
	// quickTimes went through hundreds of dead leaders in a row: see test/members.
	quickTimes = raftTimes{1500 * time.Millisecond, 3 * time.Second, 400 * time.Millisecond, 2500 * time.Millisecond, time.Second}
)

func currentTimes() raftTimes {
	return raftTimes{minElectionTimeout, maxElectionTimeout, hbInterval, lostQuorumInterval, lostQuorumCheck}
}

// tuneRaft must run before the server starts: nothing protects the variables after that.
func tuneRaft(t raftTimes) error {
	if currentTimes() != serverTimes {
		return errors.New("this version of nats-server keeps its election times somewhere else: see cmd/broker/raft.go")
	}
	minElectionTimeout, maxElectionTimeout = t.electionMin, t.electionMax
	hbInterval = t.heartbeat
	lostQuorumInterval, lostQuorumCheck = t.lostQuorum, t.lostCheck
	return nil
}
