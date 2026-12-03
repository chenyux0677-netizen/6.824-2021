package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
	for {
		args := TaskRequest{}
		reply := TaskReply{}
		callRequest(&args, &reply)

		switch reply.TaskType {
		case TaskMap:
			runMapTask(reply, mapf)
		case TaskReduce:
			runReduceTask(reply, reducef)
		case TaskWait:
			time.Sleep(time.Second)
			continue
		case TaskFinish:
			return
		default:
			log.Fatalf("unknown task type %q", reply.TaskType)
		}
		ack := TaskAck{TaskType: reply.TaskType, TaskID: reply.TaskID}
		callAck(&ack)
	}
}

func runMapTask(task TaskReply, mapf func(string, string) []KeyValue) {
	filename := task.InputFile
	file, err := os.Open(filename)
	if err != nil {
		log.Fatalf("cannot open %v", filename)
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		log.Fatalf("cannot read %v", filename)
	}
	file.Close()

	pairs := mapf(filename, string(content))
	buckets := make([][]KeyValue, task.NReduce)
	for _, kv := range pairs {
		reduceID := ihash(kv.Key) % task.NReduce
		buckets[reduceID] = append(buckets[reduceID], kv)
	}
	for reduceID, bucket := range buckets {
		outputPath := intermediateFileName(task.TaskID, reduceID)
		if err := writePairs(outputPath, bucket); err != nil {
			log.Fatalf("cannot write %v: %v", outputPath, err)
		}
	}
}

func runReduceTask(task TaskReply, reducef func(string, []string) string) {
	pairs := []KeyValue{}
	for mapID := 0; mapID < task.NMap; mapID++ {
		inputPath := intermediateFileName(mapID, task.TaskID)
		if err := readPairs(inputPath, &pairs); err != nil {
			log.Fatalf("cannot read %v: %v", inputPath, err)
		}
	}
	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].Key < pairs[j].Key
	})
	outputPath := fmt.Sprintf("mr-out-%d", task.TaskID)
	if err := writeReduceOutput(outputPath, pairs, reducef); err != nil {
		log.Fatalf("cannot write %v: %v", outputPath, err)
	}
}

func intermediateFileName(mapID, reduceID int) string {
	return fmt.Sprintf("mr-%d-%d", mapID, reduceID)
}

func writePairs(path string, pairs []KeyValue) error {
	// Publish only after the temporary file has been fully written and closed.
	file, err := ioutil.TempFile(".", ".mr-intermediate-*")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	published := false
	defer func() {
		file.Close()
		if !published {
			os.Remove(tempPath)
		}
	}()

	encoder := json.NewEncoder(file)
	for _, kv := range pairs {
		if err := encoder.Encode(kv); err != nil {
			return err
		}
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	published = true
	return nil
}

func writeReduceOutput(path string, kva []KeyValue, reducef func(string, []string) string) error {
	// Publish only after the temporary file has been fully written and closed.
	file, err := ioutil.TempFile(".", ".mr-output-*")
	if err != nil {
		return err
	}
	tempPath := file.Name()
	published := false
	defer func() {
		file.Close()
		if !published {
			os.Remove(tempPath)
		}
	}()

	for i := 0; i < len(kva); {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}

		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}
		output := reducef(kva[i].Key, values)
		if _, err := fmt.Fprintf(file, "%v %v\n", kva[i].Key, output); err != nil {
			return err
		}
		i = j
	}

	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, path); err != nil {
		return err
	}
	published = true
	return nil
}

func readPairs(path string, pairs *[]KeyValue) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	decoder := json.NewDecoder(file)

	for {
		var kv KeyValue
		err := decoder.Decode(&kv)

		if err == io.EOF {
			break // 正常读到文件末尾
		}
		if err != nil {
			return err // JSON 格式错误或文件内容不完整
		}

		*pairs = append(*pairs, kv)
	}

	return nil
}

func callRequest(args *TaskRequest, reply *TaskReply) {
	call("Coordinator.DealRequest", args, reply)
}

func callAck(args *TaskAck) {
	reply := TaskReply{}
	call("Coordinator.DealAck", args, &reply)
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	call("Coordinator.Example", &args, &reply)

	// reply.Y should be 100.
	fmt.Printf("reply.Y %v\n", reply.Y)
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
