package main

import (
	"testing"

	"github.com/nats-io/nats-server/v2/server"
)

// testedServer is the version whose election times went through test/members.
const testedServer = "2.15.4"

func TestTheServerIsTheOneThatRaftGoWasWrittenFor(t *testing.T) {
	if got := currentTimes(); got != serverTimes {
		t.Fatalf("raft.go points at private variables of nats-server %s, which reads %+v instead of %+v.\n"+
			"They were renamed or have other values. Look for them in server/raft.go of that version and change cmd/broker/raft.go.", server.VERSION, got, serverTimes)
	}
	if server.VERSION != testedServer {
		t.Fatalf("go.mod has nats-server %s and the election times of cmd/broker/raft.go were tested with %s.\n"+
			"Run `DEATHS=200 npm run test:members`. If no death leaves the cluster without a leader and no message is lost, change testedServer.", server.VERSION, testedServer)
	}
}

func TestTuneRaftRefusesAServerThatItDoesNotKnow(t *testing.T) {
	defer func(d raftTimes) {
		minElectionTimeout, maxElectionTimeout, hbInterval, lostQuorumInterval, lostQuorumCheck = d.electionMin, d.electionMax, d.heartbeat, d.lostQuorum, d.lostCheck
	}(currentTimes())
	if err := tuneRaft(quickTimes); err != nil {
		t.Fatal(err)
	}
	if got := currentTimes(); got != quickTimes {
		t.Fatalf("the server would use %+v", got)
	}
	if err := tuneRaft(quickTimes); err == nil {
		t.Fatal("it took variables with unknown values for the ones of the server")
	}
}

func TestMembersFromEnv(t *testing.T) {
	t.Setenv("POD_NAME", "nats-2")
	for text, good := range map[string]bool{
		"nats-1,nats-2,nats-3": true,
		"nats-1,nats-3,nats-4": false, // this one is not there
		"nats-1,nats-2":        false, // a majority of two is both
		"nats-1,nats-2,nats-2": false,
	} {
		t.Setenv("NATS_MEMBERS", text)
		if m, err := membersFromEnv(); (err == nil) != good || good && m.self != 1 {
			t.Errorf("%s: %+v, %v", text, m, err)
		}
	}
	t.Setenv("NATS_MEMBERS", "")
	if m, err := membersFromEnv(); m != nil || err != nil {
		t.Errorf("a broker alone: %+v, %v", m, err)
	}
}
