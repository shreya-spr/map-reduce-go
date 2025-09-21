package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

/*
TODO:
 1. Keep track of the reducers number
 2. Keep track of the status of Map operations done by: tracking how many .txt files have been processed
 3. Keep track how of many reducers have started or finished their 'aggregation' tasks.
 4. Reducer's intermediate files
*/

type Coordinator struct {
	// Your definitions here.
	inputFiles			[]string
	nReduce				int
	mapTasks			[]MapReduceTask
	reduceTasks 		[]MapReduceTask
	mapFinished			int
	reduceFinished 		int
	allMapComplete		bool
	allReduceComplete	bool
	mutex 				sync.Mutex
}

// Notifying the coordinator
func (c *Coordinator) NotifyWhenComplete(args *RequestTaskReply, reply *RequestTaskReply) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	fmt.Printf("Task %d completed: %v\n", args.TaskNo, args.Task.Task)
	
	if (args.Task.Task == Map) {
		c.mapTasks[args.TaskNo] = args.Task
	} else if (args.Task.Task == Reduce) {
		c.reduceTasks[args.TaskNo] = args.Task
	}
	return nil
}

// Requesting coordinator
func (c *Coordinator) RequestTask(args *RequestTaskReply, reply *RequestTaskReply) error {
	fmt.Println("In COORD request task...")
	c.mutex.Lock()
	defer c.mutex.Unlock()

	fmt.Printf("Map task assignment: mapFinished = %d, len(mapTasks) = %d\n", c.mapFinished, len(c.mapTasks))
	fmt.Printf("Reduce task assignment: reduceFinished = %d, len(reduceTasks) = %d\n", c.reduceFinished, len(c.reduceTasks))


	// Check if all the map tasks are done
	if (c.mapFinished < len(c.mapTasks)) {
		fmt.Println("ReqTask: check if maps done...")
		reply.TaskNo = c.mapFinished
		c.mapTasks[c.mapFinished].TimeStamp = time.Now()
		reply.Task = c.mapTasks[c.mapFinished]
		reply.Task.Status = Assigned
		reply.NReduce = c.nReduce

		c.mapFinished++
		return nil
	}

	// Handle incomplete map tasks before starting reduce
	if (!c.allMapComplete) {
		fmt.Println("ReqTask: all maps not done...")
		for index, mapTask := range c.mapTasks {
			// If map task is not finished and there has been a delay of more than 10 seconds
			if (mapTask.Status != Finished) {
				if (time.Since(mapTask.TimeStamp) > 10*time.Second) {
					// Then finish this first by assigning to the worker
					reply.TaskNo = index
					c.mapTasks[index].TimeStamp = time.Now() // reset to current time since you're starting over
					reply.Task = c.mapTasks[index]
					reply.Task.Status = Assigned
					reply.NReduce = c.nReduce
					return nil
				} else { 
					// Not finished but 10 seconds are not yet over so wait and see for a bit
					reply.Task.Task = Wait
					return nil
				}
			}
		}
		c.allMapComplete = true
	}

	// Check if all reduce tasks are done
	if (c.reduceFinished < len(c.reduceTasks)) {
		fmt.Println("ReqTask: check if reducers done...")
		// All are not yet done
		reply.TaskNo = c.reduceFinished
		c.reduceTasks[c.reduceFinished].TimeStamp = time.Now() // reset time because starting over
		reply.Task = c.reduceTasks[c.reduceFinished]
		reply.Task.Status = Assigned
		reply.NReduce = c.nReduce
		c.reduceFinished += 1 // Increment one reduce task done
		return nil
	}

	// Check if all the reduce tasks are completed
	if (!c.allReduceComplete) {
		fmt.Println("ReqTask: all reducers are not done...")
		// Iterate through the remaining reduce tasks and assign it to one of the workers
		for index, reduceTask := range c.reduceTasks {
			if (reduceTask.Status != Finished) {
				// There has been a delay of more than 10 seconds and it is still not finished. Reset and Reassign
				if (time.Since(reduceTask.TimeStamp) > 10 * time.Second) {
					reply.TaskNo = index
					c.reduceTasks[index].TimeStamp = time.Now()
					reply.Task = c.reduceTasks[index]
					reply.Task.Status = Assigned
					reply.NReduce = c.nReduce
					return nil
				} else {
					// Delay less then 10 seconds. So wait a bit 
					reply.Task.Task = Wait 
					return nil
				}
			}
		}
		c.allReduceComplete = true
	}

	fmt.Println("In reqTask: outside all loops..")
	reply.Task.Status = Status(Exit)
	return nil
}


// Your code here -- RPC handlers for the worker to call.

//
// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
//
// func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
// 	reply.Y = args.X + 1
// 	return nil
// }


//
// start a thread that listens for RPCs from worker.go
//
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

//
// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
//
func (c *Coordinator) Done() bool {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	// All jobs finished = all maps and all reduces must be done
	fmt.Println("All maps and reducers done!!")
	return c.allMapComplete && c.allReduceComplete
}

//
// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
//
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator {
		inputFiles: files,
		nReduce: nReduce,
		mapTasks: make([]MapReduceTask, len(files)),
		reduceTasks: make([]MapReduceTask, len(files)),
		mapFinished: 0,
		reduceFinished: 0,
		mutex: sync.Mutex{},
		allMapComplete: false,
		allReduceComplete: false,
	}

	// Initialise the map tasks
	for i := range c.mapTasks {
		c.mapTasks[i] = MapReduceTask{
			Task: Map,
			Status: Unassigned,
			TimeStamp: time.Now(),
			Index: i,
			InputFiles: []string{files[i]},
			OutputFiles: nil,
		}
	}

	// Initiate reduce tasks
	for i := range c.reduceTasks {
		c.reduceTasks[i] = MapReduceTask{
			Task: Map,
			Status: Unassigned,
			TimeStamp: time.Now(),
			Index: i,
			InputFiles: generateIntermediateFiles(i, len(files[i])), // output from map will be fed here
			OutputFiles: []string{fmt.Sprintf("mr-out-%d", i)},
		}
	}

	c.server()
	return &c
}

// Intermediate outputs generated by the map tasks will be input for the reduce task
func generateIntermediateFiles(i int, file int) []string {
	var inputFiles []string
	
	for j := 0; j < file; j++ {
		inputFiles = append(inputFiles, fmt.Sprintf("mr-%d-%d", j, i))
	}
	fmt.Println("All intermediate files generated...")
	return inputFiles
}
