package mr

import (
	"bufio"
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"

var (
	ErrUnexpectedFilename = errors.New("unexpected filename")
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

	// Your worker implementation here.

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			reply, err := getTask()
			if err != nil {
				return
			}

			if reply.Code == ReplyCodeExit {
				fmt.Println("MR Task has been done, worker exit")
				return
			}

			if reply.Code == ReplyCodeSuccess {
				var (
					outputFiles []*File
				)

				if reply.TaskType == TaskTypeMap {
					outputFiles, err = doMapTask(reply, mapf)
				} else if reply.TaskType == TaskTypeReduce {
					outputFiles, err = doReduceTask(reply, reducef)
				}

				if err != nil {
					fmt.Printf("do task error: %v\n", err)
					_ = finishTask(reply.TaskId, SubTaskStatusFail, outputFiles)
					return
				}

				_ = finishTask(reply.TaskId, SubTaskStatusSuccess, outputFiles)
			}
		default:
		}
	}
}

func doMapTask(reply *GetTaskReply, mapf func(string, string) []KeyValue) ([]*File, error) {
	intermediate := []KeyValue{}

	// 读取所有输入文件
	if len(reply.Files) == 0 {
		return nil, errors.New("no input file")
	}

	filename := reply.Files[0].FilePath

	file, err := os.Open(filename)
	if err != nil {
		return nil, errors.New(fmt.Sprintf("cannot open %s\n", filename))
	}
	content, err := ioutil.ReadAll(file)
	if err != nil {
		return nil, errors.New(fmt.Sprintf("cannot read %s\n", filename))
	}
	file.Close()
	kva := mapf(filename, string(content))
	intermediate = append(intermediate, kva...)

	nReduce := reply.NReduce

	// 创建nReduce个bucket存放中间结果
	buckets := make([][]KeyValue, nReduce)
	for i := 0; i < nReduce; i++ {
		buckets[i] = make([]KeyValue, 0)
	}

	// 将中间结果映射到bucket中
	for _, kv := range intermediate {
		key := ihash(kv.Key) % nReduce
		buckets[key] = append(buckets[key], kv)
	}

	// 排序
	for _, bucket := range buckets {
		sort.Slice(bucket, func(i, j int) bool {
			return bucket[i].Key < bucket[j].Key
		})
	}

	outputFils := make([]*File, 0)

	if err := os.MkdirAll("./intermediate", 0755); err != nil {
		fmt.Printf("make directory error: %v\n", err)
		return nil, err
	}

	for i, bucket := range buckets {
		outputFilename := MakeIntermediateFileName(reply.TaskId, i+1)
		outputFile, err := os.Create(outputFilename)
		if err != nil {
			fmt.Printf("create map output file error: %v\n", err)
			return nil, err
		}

		for _, kv := range bucket {
			_, err := outputFile.WriteString(convertKVToRow(kv))
			if err != nil {
				fmt.Printf("write map output file error: %v\n", err)
				return nil, err
			}
		}

		if err := outputFile.Close(); err != nil {
			fmt.Printf("close map output file error: %v\n", err)
			return nil, err
		}

		outputFils = append(outputFils, &File{
			FilePath: outputFilename,
		})
	}

	return outputFils, nil
}

func convertKVToRow(kv KeyValue) string {
	return fmt.Sprintf("%s %s\n", kv.Key, kv.Value)
}

func finishTask(taskId int, taskStatus SubTaskStatus, outputFiles []*File) error {
	args := FinishTaskArgs{
		TaskId:      taskId,
		TaskStatus:  taskStatus,
		OutputFiles: outputFiles,
	}
	reply := FinishTaskReply{}

	ok := call("Coordinator.FinishTask", &args, &reply)
	if !ok {
		return errors.New("call FinishTask error")
	}

	return nil
}

func getTask() (*GetTaskReply, error) {
	args := GetTaskArgs{}
	reply := GetTaskReply{}

	ok := call("Coordinator.GetTask", &args, &reply)
	if !ok {
		return nil, errors.New("call GetTask error")
	}

	return &reply, nil
}

func doReduceTask(reply *GetTaskReply, reducef func(string, []string) string) ([]*File, error) {
	// 读取所有输入文件
	if len(reply.Files) == 0 {
		return nil, errors.New("no input file")
	}

	kvs := make([]KeyValue, 0)

	for _, intputFile := range reply.Files {
		filename := intputFile.FilePath
		file, err := os.Open(filename)
		if err != nil {
			return nil, errors.New(fmt.Sprintf("cannot open %s", filename))
		}

		scanner := bufio.NewScanner(file)

		for scanner.Scan() {
			row := scanner.Text()
			subStrs := strings.Split(row, " ")

			if len(subStrs) != 2 {
				continue
			}

			kv := KeyValue{
				Key:   strings.TrimSpace(subStrs[0]),
				Value: strings.TrimSpace(subStrs[1]),
			}

			kvs = append(kvs, kv)
		}

		file.Close()
	}

	sort.Slice(kvs, func(i, j int) bool {
		return kvs[i].Key < kvs[j].Key
	})

	// 暂时用名，加上任务id，防止冲突
	outputFilename := MakeOutputFileName(reply.TaskId, reply.Key)
	ofile, _ := os.Create(outputFilename)

	i := 0
	for i < len(kvs) {
		j := i + 1
		for j < len(kvs) && kvs[j].Key == kvs[i].Key {
			j++
		}
		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kvs[k].Value)
		}
		output := reducef(kvs[i].Key, values)

		// this is the correct format for each line of Reduce output.
		fmt.Fprintf(ofile, "%v %v\n", kvs[i].Key, output)

		i = j
	}

	ofile.Close()

	outputFile := &File{
		FilePath: outputFilename,
	}

	return []*File{outputFile}, nil
}

func MakeIntermediateFileName(mapTaskId, n int) string {
	return fmt.Sprintf("./intermediate/mr-%d-%d", mapTaskId, n)
}

func MakeOutputFileName(reduceTaskId, n int) string {
	if reduceTaskId != 0 {
		return fmt.Sprintf("./mr-out-%d-%d", reduceTaskId, n)
	}
	return fmt.Sprintf("./mr-out-%d", n)
}

func ExtractNFromIntermediateFilePath(filePath string) (int, error) {
	subStrs := strings.Split(filePath, "/")
	if len(subStrs) == 0 {
		return 0, ErrUnexpectedFilename
	}

	filename := subStrs[len(subStrs)-1]

	subStrs = strings.Split(filename, "-")
	if len(subStrs) != 3 {
		return 0, ErrUnexpectedFilename
	}

	n, err := strconv.ParseInt(subStrs[2], 10, 64)
	if err != nil {
		return 0, ErrUnexpectedFilename
	}

	return int(n), nil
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

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
//func CallExample() {
//
//	// declare an argument structure.
//	args := ExampleArgs{}
//
//	// fill in the argument(s).
//	args.X = 99
//
//	// declare a reply structure.
//	reply := ExampleReply{}
//
//	// send the RPC request, wait for the reply.
//	// the "Coordinator.Example" tells the
//	// receiving server that we'd like to call
//	// the Example() method of struct Coordinator.
//	ok := call("Coordinator.Example", &args, &reply)
//	if ok {
//		// reply.Y should be 100.
//		fmt.Printf("reply.Y %v\n", reply.Y)
//	} else {
//		fmt.Printf("call failed!\n")
//	}
//}
