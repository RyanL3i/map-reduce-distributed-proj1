package mapreduce

import (
	"fmt"
	"sync"
)

// $chedule() starts and waits for all tasks in the given phase (mapPhase
// or reducePhase). the mapFiles argument holds the names of the files that
// are the inputs to the map phase, one per map task. nReduce is the
// number of reduce tasks. the registerChan argument yields a stream
// of registered workers; each item is the worker's RPC address,
// suitable for passing to call(). registerCh@n will yield all
// existing registered workers (if any) and new ones as they register.
func schedule(jobName string, mapFiles []string, nReduce int, phase jobPhase, registerChan chan string) {
	var ntasks int
	var n_other int // number of inputs (for reduce) or outputs (for map)
	switch phase {
	case mapPhase:
		ntasks = len(mapFiles)
		n_other = nReduce
	case reducePhase:
		ntasks = nReduce
		n_other = len(mapFiles)
	}

	fmt.Printf("Schedule: %v %v tasks (%d I/Os)\n", ntasks, phase, n_other)

	// All ntasks tasks have to be scheduled on workers. Once all tasks
	// have completed successfully, schedule() should return.
	//
	// Your code here (Part #2, 2B).
	//

	// essentially blocks until counter (wg) reached 0 --> tasks are done
	// counter decreases through wg.Done(), which will be called after each task is done
	var wg sync.WaitGroup
	wg.Add(ntasks)

	// for each task
	for taskNum := 0; taskNum < ntasks; taskNum++ {
		// goroutine for concurrency
		go func(task int) {
			// decrements wg at end of gorountine (defer)
			defer wg.Done()

			// make arguments for assigning worker task
			args := DoTaskArgs{
				JobName:       jobName,
				Phase:         phase,
				TaskNumber:    task,
				NumOtherPhase: n_other,
			}

			// a map phase only argument
			if phase == mapPhase {
				args.File = mapFiles[task]
			}

			// part b, retry loop

			for {
				worker := <-registerChan

				success := call(worker, "Worker.DoTask", args, nil)

				if success {
					go func() {
						registerChan <- worker
					}()

					break
				}
			}
			// listen for worker
			// worker := <-registerChan

			// // send args to worker using RPC and wait for res
			// call(worker, "Worker.DoTask", args, nil)

			// // put worker back in pool (need "go func()" to prevent blocking )
			// go func() {
			// 	registerChan <- worker
			// }()

		}(taskNum)
	}

	// blocks until wg reaches 0 (means all tasks are completed)
	wg.Wait()

	fmt.Printf("Schedule: %v done\n", phase)
}
