package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

import "os"
import "strconv"

type ReplyCode byte

const (
	ReplyCodeSuccess       ReplyCode = 1 // 成功获取任务
	ReplyCodeNoMoreTask    ReplyCode = 2 // 暂时没有任务
	ReplyCodeExit          ReplyCode = 3 // 任务完成，Worker应该退出
	ReplyCodeInvalidTaskId ReplyCode = 4 // 无效任务id
)

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.
type GetTaskArgs struct{}

type GetTaskReply struct {
	Code     ReplyCode
	Key      int
	TaskId   int
	TaskType TaskType
	Files    []*File
	NReduce  int
}

type FinishTaskArgs struct {
	TaskId      int
	TaskStatus  SubTaskStatus
	OutputFiles []*File
}

type FinishTaskReply struct {
	Code ReplyCode
}

// Cook up a unique-ish UNIX-domain socket name
// in /var/tmp, for the coordinator.
// Can't use the current directory since
// Athena AFS doesn't support UNIX-domain sockets.
func coordinatorSock() string {
	s := "/var/tmp/5840-mr-"
	s += strconv.Itoa(os.Getuid())
	return s
}
