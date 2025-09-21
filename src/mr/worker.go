package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io/ioutil"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

//
// Map functions return a slice of KeyValue.
//
type KeyValue struct {
	Key   string
	Value string
}

//
// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
//
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}


//
// main/mrworker.go calls this function.
//
// Here, this worker node calls :
// 'mapf' function to process input data and generate intermediate k:V pairs
// 'reducef' function to process the intermediate K:V pairs and produce output
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {
		// Infinite loop
		for {
			args := RequestTaskReply{}
			reply := RequestTaskReply{}

			// Worker requests task to coordinator through RPC Call
			fmt.Println("Sending task request...")
			res := call("Coordinator.RequestTask", &args, &reply)

			if (!res) {
				break
			}

			switch reply.Task.Task {
			case Map:
				// Map task
				doMap(&reply, mapf)

			case Reduce:
				doReduce(&reply, reducef)

			case Wait:
				time.Sleep(1 * time.Second)

			case Exit:
				os.Exit(0)

			default:
				time.Sleep(1*time.Second)
			}
		}
}

func doReduce(reply *RequestTaskReply, reducef func(string, []string) string) {
	// Fetch intermediate data produced by map tasks
	intermediate := []KeyValue{} 

	// Goes through the intermediate files (which are input files to reducer) sent by map
	for m := 0; m < len(reply.Task.InputFiles); m++ {
		// Opens that file
		file, err := os.Open(reply.Task.InputFiles[m])
		if err != nil {
			log.Fatalf("cannot open %v", reply.Task.InputFiles[m])
		}
		// Decodes those mar-MapID-reduceID files
		dec := json.NewDecoder(file)
		
		// Goes through all the key-value pairs in that and adds to intermediate slice array
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			intermediate = append(intermediate, kv)
		}
		file.Close()
	}

	// Sort intermediate k:v by key so that the files with the same key are adjacent to each other
	fmt.Printf("Reduce task started: Sorting...")
	sort.Slice(intermediate, func(i, j int) bool {
		return intermediate[i].Key < intermediate[j].Key
	})

	/*
	After this you would get
	[
	{"hello", "1"},
	{"hello", "1"},
	{"world", "1"}
	]
	*/

	// Create output file
	fmt.Printf("Reduce task: Creating output file")
	oname := fmt.Sprintf("mr-out-%d", reply.Task.Index)
	ofile, _ := os.CreateTemp("", oname)

	// Reduce worker iterates over the sorted intermediate data
	// Groups the similar ones by key
	// For each unique intermediate key encountered, it gathers all the corresponding intermediate values. Adds it into the slide 'values'
	i := 0
	for i < len(intermediate) {
		j := i + 1
		// Grouping
		for j < len(intermediate) && intermediate[j].Key == intermediate[i].Key {
			j++			
		}

		values := []string{}

		for k := i; k < j; k++ {
			values = append(values, intermediate[k].Value)
		}

		// Apply reducef and get a smaller set of output values
		output := reducef(intermediate[i].Key, values)

		fmt.Fprintf(ofile, "%v %v\n", intermediate[i].Key, output)
		i = j
	}
	// Close output file
	ofile.Close()

	// Rename output file
	os.Rename(ofile.Name(), oname)

	// Update task status and notify the coordinator
	reply.Task.Status = Finished
	replyEx := RequestTaskReply{}
	fmt.Println("Notifying completion...")
	call("Coordinator.NotifyWhenComplete", &reply, &replyEx)
}

// Map task:
// A worker has to:
// read contents of the corresponding input split.
// Parse key/value pairs out of the input data and passes each pair to the user-defined Map function. 
// The intermediate key/value pairs produced by the Map function are buffered in memory

func doMap(reply *RequestTaskReply, mapf func(string, string) []KeyValue) {
	// Open the file
	file, err := os.Open(reply.Task.InputFiles[0])

	if (err != nil) {
		log.Fatalf("Cannot open the %v", reply.Task.InputFiles[0])
	}

	// Read the contents of the file and store it in memory ('content')
	content, err := ioutil.ReadAll(file)
	if (err != nil) {
		log.Fatalf("Cannot open %v", reply.Task.InputFiles[0])
	}

	// Close it after reading to save system's resources
	file.Close()

	// Use the mapf function to extract the Key-Value pairs from the file
	// This returns a slice of Key-Value pairs
	kva := mapf(reply.Task.InputFiles[0], string(content))
	/* If its a word-count program, then mapf on "hello world hello" returns
	[]KeyValue{
	{"hello", "1"},
	{"world", "1"},
	{"hello", "1"},
	}
	*/

	// Store intermediate results
	// For this, create buckets equal to the number of reduce tasks (NReduce)
	intermediate := make([][]KeyValue, reply.NReduce)

	// Go through extracted key- value pairs
	// Assign it to a bucket based on hash function value
	for _, kv := range kva {
		r := ihash(kv.Key) % reply.NReduce
		intermediate[r] = append(intermediate[r], kv)
	}

	// Iterate over each bucket 'r'
	// Write the date to a temporary file `mr-MapID-ReduceID`
	for r, kva := range intermediate {
		oname := fmt.Sprintf("mr-%d-%d", reply.Task.Index, r)
		ofile, _ := os.CreateTemp("", oname)

		enc := json.NewEncoder(ofile)

		for _, kv := range kva {
			enc.Encode(&kv)
		}
		ofile.Close()
		os.Rename(ofile.Name(), oname)
	}

	// Update server state of the task, by calling the RPC NotifyComplete
	// This is to notify the coordinator of completion
	reply.Task.Status = Finished
	replyEx := RequestTaskReply{}
	fmt.Println("Notifying completion...")
	call("Coordinator.NotifyWhenComplete", &reply, &replyEx)
}

// example function to show how to make an RPC call to the coordinator.

// 	// declare an argument structure.
// 	args := ExampleArgs{}

// 	// fill in the argument(s).
// 	args.X = 99

// 	// declare a reply structure.
// 	reply := ExampleReply{}

// 	// send the RPC request, wait for the reply.
// 	// the "Coordinator.Example" tells the
// 	// receiving server that we'd like to call
// 	// the Example() method of struct Coordinator.
// 	ok := call("Coordinator.Example", &args, &reply)
// 	if ok {
// 		// reply.Y should be 100.
// 		fmt.Printf("reply.Y %v\n", reply.Y)
// 	} else {
// 		fmt.Printf("call failed!\n")
// 	}
// }

//
// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
//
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
