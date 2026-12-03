package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import (
	"os"
	"strconv"
)

const (
	TaskMap    = "MAP"
	TaskReduce = "REDUCE"
	TaskWait   = "wait"
	TaskFinish = "finish"
)

type TaskRequest struct{}

// TaskReply carries the information needed for the assigned task.
type TaskReply struct {
	TaskType  string
	TaskID    int
	InputFile string
	NReduce   int
	NMap      int
}

type TaskAck struct {
	TaskType string
	TaskID   int
}

// ExampleArgs and ExampleReply demonstrate the RPC argument format.
type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/824-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
