package raft

//
// this is an outline of the API that raft must expose to
// the service (or tester). see comments below for
// each of these functions for more details.
//
// rf = Make(...)
//   create a new Raft server.
// rf.Start(command interface{}) (index, term, isleader)
//   start agreement on a new log entry
// rf.GetState() (term, isLeader)
//   ask a Raft for its current term, and whether it thinks it is leader
// ApplyMsg
//   each time a new entry is committed to the log, each Raft peer
//   should send an ApplyMsg to the service (or tester)
//   in the same server.
//

import (
	//	"bytes"

	//"go/doc/comment"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.824/labgob"
	"6.824/labrpc"
)

func max(a int, b int) int {
	ans := a
	if b > a {
		ans = b
	}
	return ans
}

func min(a int, b int) int {
	ans := a
	if b < a {
		ans = b
	}
	return ans
}

const heartsbeatsTimeout = 100 * time.Millisecond

// as each Raft peer becomes aware that successive log entries are
// committed, the peer should send an ApplyMsg to the service (or
// tester) on the same server, via the applyCh passed to Make(). set
// CommandValid to true to indicate that the ApplyMsg contains a newly
// committed log entry.
//
// in part 2D you'll want to send other kinds of messages (e.g.,
// snapshots) on the applyCh, but set CommandValid to false for these
// other uses.
type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int

	// For 2D:
	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}

type LogEntry struct {
	Term    int
	Command interface{}
}

// A Go object implementing a single Raft peer.
type Raft struct {
	mu            sync.Mutex          // Lock to protect shared access to this peer's state
	peers         []*labrpc.ClientEnd // RPC end points of all peers
	persister     *Persister          // Object to hold this peer's persisted state
	me            int                 // this peer's index into peers[]
	dead          int32               // set by Kill()
	currentTerm   int
	votedFor      int
	ticketsGot    int
	isleader      bool
	lastHeartbeat time.Time
	logs          []LogEntry
	commitIndex   int
	lastApplied   int
	nextIndex     []int
	matchIndex    []int
	applyCh       chan ApplyMsg
	applyNotify   chan struct{}
	stopCh        chan struct{}
	// Your data here (2A, 2B, 2C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.

}

func (rf *Raft) notifyApply() {
	select {
	case rf.applyNotify <- struct{}{}:
	default:
	}
}
func (rf *Raft) applyLoop() {
	for {
		select {
		case <-rf.applyNotify:
		case <-rf.stopCh:
			return
		}
		for {
			rf.mu.Lock()
			if rf.lastApplied >= rf.commitIndex {
				rf.mu.Unlock()
				break
			}
			index := rf.lastApplied + 1
			msg := ApplyMsg{
				CommandValid: true,
				Command:      rf.logs[index].Command,
				CommandIndex: index,
			}
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.stopCh:
				return
			}
			rf.mu.Lock()
			rf.lastApplied = index
			rf.mu.Unlock()
		}
	}
}
func (rf *Raft) InitLeader() {
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.nextIndex {
		rf.nextIndex[i] = len(rf.logs)
	}
}
func (rf *Raft) UpdateTerm(newTerm int) {
	rf.currentTerm = newTerm
	rf.votedFor = -1
}

func (rf *Raft) IsNewer(term int, index int) bool {
	if rf.logs[len(rf.logs)-1].Term > term {
		return false
	}
	if rf.logs[len(rf.logs)-1].Term == term {
		if len(rf.logs) > index+1 {
			return false
		}
	}
	return true
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	var term int
	var isleader bool
	term = rf.currentTerm
	isleader = rf.isleader
	// Your code here (2A).
	return term, isleader
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
func (rf *Raft) persist() {
	// Your code here (2C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// data := w.Bytes()
	// rf.persister.SaveRaftState(data)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (2C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// A service wants to switch to snapshot.  Only do so if Raft hasn't
// have more recent info since it communicate the snapshot on applyCh.
func (rf *Raft) CondInstallSnapshot(lastIncludedTerm int, lastIncludedIndex int, snapshot []byte) bool {

	// Your code here (2D).

	return true
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (2D).

}

type AppendEntriesArgs struct {
	TypeMsg      bool
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term         int
	SuccessTerm  bool
	SuccessIndex bool
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.SuccessIndex = true
	reply.SuccessTerm = true
	if args.Term < rf.currentTerm {
		reply.SuccessTerm = false
		reply.Term = rf.currentTerm
		return
	} else {
		rf.lastHeartbeat = time.Now()
		if args.Term > rf.currentTerm {
			rf.isleader = false
			rf.UpdateTerm(args.Term)
		}
		reply.Term = rf.currentTerm
	}
	rf.lastHeartbeat = time.Now()
	if args.PrevLogIndex >= len(rf.logs) || rf.logs[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.SuccessIndex = false
		return
	}
	for j, entry := range args.Entries {
		index := args.PrevLogIndex + 1 + j
		if index >= len(rf.logs) {
			// follower 从这里开始缺少日志。
			rf.logs = append(rf.logs, args.Entries[j:]...)
			break
		}
		if rf.logs[index].Term != entry.Term {
			// 同一索引上的日志任期不同，从这里开始冲突。
			rf.logs = append(rf.logs[:index], args.Entries[j:]...)
			break
		}
	}

	if rf.commitIndex < args.LeaderCommit {
		rf.commitIndex = min(args.LeaderCommit, len(rf.logs)-1)
	}
	rf.notifyApply()

}

func (rf *Raft) sendAppendEntries(server int, args *AppendEntriesArgs, reply *AppendEntriesReply) bool {
	ok := rf.peers[server].Call("Raft.AppendEntries", args, reply)
	return ok
}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!
type RequestVoteArgs struct {
	// Your data here (2A, 2B).
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	// Your data here (2A).
	Term        int
	VoteGranted bool
}

// example RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	// Your code here (2A, 2B).
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.VoteGranted = false
	if args.Term >= rf.currentTerm {
		if args.Term > rf.currentTerm {
			rf.isleader = false
			rf.UpdateTerm(args.Term)
		}
		if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && rf.IsNewer(args.LastLogTerm, args.LastLogIndex) {
			rf.lastHeartbeat = time.Now()
			reply.VoteGranted = true
			rf.votedFor = args.CandidateId
		}
	}
	reply.Term = rf.currentTerm
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election. even if the Raft instance has been killed,
// this function should return gracefully.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	index := -1
	rf.mu.Lock()
	term := rf.currentTerm
	isLeader := rf.isleader
	if isLeader {
		index = len(rf.logs)
		rf.logs = append(rf.logs, LogEntry{Term: term, Command: command})
	}
	rf.mu.Unlock()

	return index, term, isLeader
}

func (rf *Raft) leaderLoop() {
	for rf.killed() == false {
		time.Sleep(heartsbeatsTimeout)
		for index := range rf.peers {
			if index == rf.me {
				continue
			}
			rf.mu.Lock()
			isLeader := rf.isleader
			if isLeader == false {
				rf.mu.Unlock()
				return
			}
			// 复制切片中的日志项，得到独立的底层数组。
			entries := append([]LogEntry(nil), rf.logs[rf.nextIndex[index]:]...)
			args := AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: rf.nextIndex[index] - 1,
				PrevLogTerm:  rf.logs[rf.nextIndex[index]-1].Term,
				LeaderCommit: rf.commitIndex,
				Entries:      entries,
			}
			rf.mu.Unlock()
			reply := AppendEntriesReply{}
			go func(server int, args AppendEntriesArgs) {
				if rf.sendAppendEntries(server, &args, &reply) == false {
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.currentTerm > args.Term && rf.currentTerm >= reply.Term {
					return
				}
				if reply.SuccessTerm == false {
					rf.UpdateTerm(reply.Term)
					rf.isleader = false
					return
				}
				if reply.SuccessIndex == false {
					if rf.nextIndex[server] == args.PrevLogIndex+1 {
						rf.nextIndex[server] = max(rf.nextIndex[server]-1, rf.matchIndex[server]+1)
					}
					return
				}
				confirmedIndex := args.PrevLogIndex + len(args.Entries)
				rf.matchIndex[server] = max(rf.matchIndex[server], confirmedIndex)
				rf.nextIndex[server] = max(rf.nextIndex[server], confirmedIndex+1)
				for i := confirmedIndex; i >= rf.commitIndex; i-- {
					var count int = 1
					for j, value := range rf.matchIndex {
						if j == rf.me {
							continue
						}
						if value >= i {
							count++
						}
						if 2*count > len(rf.peers) && rf.logs[i].Term == rf.currentTerm {
							rf.commitIndex = i
							break
						}
					}
				}
				rf.notifyApply()
			}(index, args)

		}
	}
}

// the tester doesn't halt goroutines created by Raft after each test,
// but it does call the Kill() method. your code can use killed() to
// check whether Kill() has been called. the use of atomic avoids the
// need for a lock.
//
// the issue is that long-running goroutines use memory and may chew
// up CPU time, perhaps causing later tests to fail and generating
// confusing debug output. any goroutine with a long-running loop
// should call killed() to check whether it should stop.
func (rf *Raft) Kill() {
	if atomic.CompareAndSwapInt32(&rf.dead, 0, 1) {
		close(rf.stopCh)
	}
	// Your code here, if desired.
}

func (rf *Raft) killed() bool {
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
}

// The ticker go routine starts a new election if this peer hasn't received
// heartsbeats recently.
func (rf *Raft) ticker() {
	for rf.killed() == false {
		rf.mu.Lock()
		isLeader := rf.isleader
		rf.mu.Unlock()

		if isLeader {
			rf.leaderLoop()
		} else {
			time.Sleep(10 * time.Millisecond)
			rf.mu.Lock()
			timedOut := time.Since(rf.lastHeartbeat) > 2*heartsbeatsTimeout
			rf.mu.Unlock()
			if timedOut {
				time.Sleep(time.Duration(rand.Intn(100)) * time.Millisecond)
				rf.mu.Lock()
				if rf.isleader || time.Since(rf.lastHeartbeat) <= 2*heartsbeatsTimeout {
					rf.mu.Unlock()
					continue
				}
				rf.UpdateTerm(rf.currentTerm + 1)
				rf.votedFor = rf.me
				rf.ticketsGot = 1
				rf.lastHeartbeat = time.Now()
				args := RequestVoteArgs{
					Term:         rf.currentTerm,
					CandidateId:  rf.me,
					LastLogIndex: len(rf.logs) - 1,
					LastLogTerm:  rf.logs[len(rf.logs)-1].Term,
				}
				rf.mu.Unlock()
				for index := range rf.peers {
					if index == rf.me {
						continue
					}
					go func(server int, args RequestVoteArgs) {
						reply := RequestVoteReply{}
						if !rf.sendRequestVote(server, &args, &reply) {
							return
						}
						rf.mu.Lock()
						defer rf.mu.Unlock()
						//判断是不是发现了更高的任期
						if reply.Term > rf.currentTerm {
							rf.UpdateTerm(reply.Term)
							rf.isleader = false
						}
						//判断是不是在别的地方已经变成了更高的任期
						if rf.currentTerm > args.Term {
							return
						}
						if rf.isleader == false && reply.VoteGranted == true {
							rf.ticketsGot++
							if 2*rf.ticketsGot > len(rf.peers) {
								rf.isleader = true
								rf.InitLeader()
								return
							}
						}
					}(index, args)
				}
			}
		}
		// Your code here to check if a leader election should
		// be started and to randomize sleeping time using
		// time.Sleep().

	}
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd, me int,
	persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.ticketsGot = 0
	rf.votedFor = -1
	rf.isleader = false
	rf.lastHeartbeat = time.Now()
	rf.currentTerm = 0
	rf.commitIndex = 0
	rf.lastApplied = 0
	rf.applyCh = applyCh
	rf.logs = make([]LogEntry, 1)
	rf.applyNotify = make(chan struct{}, 1)
	rf.stopCh = make(chan struct{})
	// Your initialization code here (2A, 2B, 2C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.applyLoop()
	go rf.ticker()

	return rf
}
