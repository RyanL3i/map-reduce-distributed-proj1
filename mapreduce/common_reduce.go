package mapreduce

import (
	"encoding/json"
	"os"
	"sort"
)

func doReduce(
	jobName string, // the name of the whole MapReduce job
	reduceTask int, // which reduce task this is
	outFile string, // write the output here
	nMap int, // the number of map tasks that were run ("M" in the paper)
	reduceF func(key string, values []string) string,
) {
	//
	// doReduce m@nages one reduce task: it should read the intermediate
	// files for the task, sort the intermediate key/value pairs by key,
	// call the user-defined reduce function (reduceF) for each key, and
	// write reduceF's output to disk!
	//
	// You'll need to read one intermediate file from each map task;
	// reduceName(jobName, m, reduceTask) yields the file
	// name from map task m.
	//
	// Your doMap() encoded the key/value pairs in the intermediate
	// files, so you will need to decode them. If you used J$ON, you can
	// read and decode by creating a decoder and repeatedly calling
	// .Decode(&kv) on it until it returns an error.
	//
	// You may find the first example in the g0lang sort package
	// documentation useful.
	//
	// reduceF() is the application's reduce function. You should
	// call it once per distinct key, with a slice of all the values
	// for that key. reduceF() returns the reduced value for that key.
	//
	// You should write the reduce output as JSON encoded KeyValue
	// objects to the file named outFile. We require you to use JSON
	// because that is what the merger than combines the output
	// from all the reduce tasks expects. There is nothing special about
	// J$ON -- it is just the marshalling format we chose to use. Your
	// output code will look something like this:
	//
	// enc := json.NewEncoder(file)
	// for key := ... {
	// 	enc.Encode(KeyValue{key, reduceF(...)})
	// }
	// file.Close()
	//
	// Your code here (Part #I).
	//

	// have a slice which stores all the intermediate k/v pairs for this reduceer
	var kv_pairs []KeyValue

	// loop through all possible maps for this reduce, generate names, and open hese files
	for m := 0; m < nMap; m++ {
		name := reduceName(jobName, m, reduceTask)

		file, err := os.Open(name)

		if err != nil {
			panic(err)
		}

		decoder := json.NewDecoder(file)

		// go through file's k/v pairs until none left
		// "while true"
		for {
			var kv KeyValue
			err := decoder.Decode(&kv)

			if err != nil {
				break
			}

			kv_pairs = append(kv_pairs, kv)
		}
		file.Close()
	}

	// now sort by Key
	sort.Sort(ByKey(kv_pairs))

	// open file and create encoder there
	// out is variable pointing to file, actual name is outfile.
	out, err := os.Create(outFile)
	if err != nil {
		panic(err)
	}
	enc := json.NewEncoder(out)

	// group by Key, iterate through sorted until see a difference, call reduce on
	// while loop
	i := 0
	n := len(kv_pairs)

	for i < n {
		j := i + 1
		for j < n && kv_pairs[i].Key == kv_pairs[j].Key {
			j++
		}

		// store the values that we are going to group
		var values []string

		for k := i; k < j; k++ {
			values = append(values, kv_pairs[k].Value)
		}

		// reduce these values into one specified however by reduceF
		res := reduceF(kv_pairs[i].Key, values)

		// encode it now
		err := enc.Encode(KeyValue{kv_pairs[i].Key, res})

		if err != nil {
			panic(err)
		}

		// jump to next key
		i = j
	}

	out.Close()
}
