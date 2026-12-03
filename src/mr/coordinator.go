package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const taskTimeout = 10 * time.Second

type Coordinator struct {
	// mu protects the task assignment and completion state below.
	mu      sync.Mutex
	files   []string
	nReduce int
	nMap    int

	mapAssigned   int
	mapCompleted  int
	mapDone       []bool
	mapRetryAt    time.Time
	mapRetryQueue []int

	reduceAssigned   int
	reduceCompleted  int
	reduceDone       []bool
	reduceRetryAt    time.Time
	reduceRetryQueue []int
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) DealRequest(args *TaskRequest, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.mapCompleted < c.nMap {
		if c.mapAssigned < c.nMap {
			taskID := c.mapAssigned
			c.mapAssigned++
			if c.mapAssigned == c.nMap {
				c.mapRetryAt = time.Now().Add(taskTimeout)
			}
			c.setMapReply(reply, taskID)
			return nil
		}

		if taskID, ok := nextRetryTask(c.mapDone, &c.mapRetryQueue, &c.mapRetryAt); ok {
			c.setMapReply(reply, taskID)
			return nil
		}

		reply.TaskType = TaskWait
		return nil
	}

	if c.reduceCompleted < c.nReduce {
		if c.reduceAssigned < c.nReduce {
			taskID := c.reduceAssigned
			c.reduceAssigned++
			if c.reduceAssigned == c.nReduce {
				c.reduceRetryAt = time.Now().Add(taskTimeout)
			}
			c.setReduceReply(reply, taskID)
			return nil
		}

		if taskID, ok := nextRetryTask(c.reduceDone, &c.reduceRetryQueue, &c.reduceRetryAt); ok {
			c.setReduceReply(reply, taskID)
			return nil
		}

		reply.TaskType = TaskWait
		return nil
	}

	reply.TaskType = TaskFinish
	return nil
}

func (c *Coordinator) setMapReply(reply *TaskReply, taskID int) {
	reply.TaskType = TaskMap
	reply.TaskID = taskID
	reply.InputFile = c.files[taskID]
	reply.NReduce = c.nReduce
}

func (c *Coordinator) setReduceReply(reply *TaskReply, taskID int) {
	reply.TaskType = TaskReduce
	reply.TaskID = taskID
	reply.NMap = c.nMap
}

func (c *Coordinator) DealAck(args *TaskAck, reply *TaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch args.TaskType {
	case TaskMap:
		if args.TaskID < 0 || args.TaskID >= c.mapAssigned || args.TaskID >= c.nMap {
			return nil
		}
		if !c.mapDone[args.TaskID] {
			c.mapDone[args.TaskID] = true
			c.mapCompleted++
		}
	case TaskReduce:
		if args.TaskID < 0 || args.TaskID >= c.reduceAssigned || args.TaskID >= c.nReduce {
			return nil
		}
		if !c.reduceDone[args.TaskID] {
			c.reduceDone[args.TaskID] = true
			c.reduceCompleted++
		}
	}
	return nil
}

// nextRetryTask returns a task ID and whether an unfinished task was found.
// queue holds the current retry batch; retryAt is its next start time.
// The caller holds c.mu while using this helper.
func nextRetryTask(done []bool, queue *[]int, retryAt *time.Time) (int, bool) {
	now := time.Now()
	if now.Before(*retryAt) {
		return 0, false
	}

	// Build a batch of unfinished tasks when the timeout expires.
	if len(*queue) == 0 {
		for taskID, completed := range done {
			if !completed {
				*queue = append(*queue, taskID)
			}
		}
	}

	// Skip tasks that completed while they were waiting in the queue.
	for len(*queue) > 0 {
		taskID := (*queue)[0]
		*queue = (*queue)[1:]
		if done[taskID] {
			continue
		}
		if len(*queue) == 0 {
			*retryAt = now.Add(taskTimeout)
		}
		return taskID, true
	}

	*retryAt = now.Add(taskTimeout)
	return 0, false
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reduceCompleted == c.nReduce
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}
	c.files = files
	c.nReduce = nReduce
	c.nMap = len(files)
	c.mapDone = make([]bool, c.nMap)
	c.reduceDone = make([]bool, c.nReduce)
	c.server()
	return &c
}
