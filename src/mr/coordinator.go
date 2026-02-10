package mr

import (
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type MRTaskState byte

const (
	MRTaskStateMap    MRTaskState = 1
	MRTaskStateReduce MRTaskState = 2
	MRTaskStateDone   MRTaskState = 3
)

type SubTaskStatus byte

const (
	SubTaskStatusPending SubTaskStatus = 0
	SubTaskStatusDoing   SubTaskStatus = 1
	SubTaskStatusSuccess SubTaskStatus = 2
	SubTaskStatusFail    SubTaskStatus = 3
)

type TaskType byte

const (
	TaskTypeMap    TaskType = 1
	TaskTypeReduce TaskType = 2
)

var (
	ErrInternal = errors.New("internal error")
)

type Coordinator struct {
	// Your definitions here.
	lock sync.Mutex // 互斥锁

	taskIdGenerator atomic.Int64

	doneSignal chan struct{} // 所有任务完成的信号

	wg *sync.WaitGroup // 异步任务wait group

	nReduce int // reduce task的数量

	inputFiles []*File // 整个任务的输入文件，每个文件对应一个split

	state MRTaskState // MR任务阶段，1 - Map, 2 - Reduce, 3 - Done

	pendingMapTasks   *SubTask         // 等待处理的任务
	handlingMapTasks  *SubTask         // 处理中的任务
	successMapTasks   *SubTask         // 已经处理成功的任务
	failMapTasks      *SubTask         // 处理失败的任务
	successMapTaskCnt int              // 成功的map task数量
	mapTasks          map[int]*SubTask // 所有map任务，key = task id

	pendingReduceTasks   *SubTask         // 等待处理的任务
	handlingReduceTasks  *SubTask         // 处理中的任务
	successReduceTasks   *SubTask         // 已经处理成功的任务
	failReduceTasks      *SubTask         // 处理失败的任务
	successReduceTaskCnt int              // 成功的reduce task数量
	reduceTasks          map[int]*SubTask // 所有reduce任务，key = task id

}

// File 通用的File结构体
type File struct {
	FileId   int    // 文件id
	FilePath string // 文件路径
}

// SubTask 子任务，可以是MapTask或ReduceTask
type SubTask struct {
	key         int           // 任务key，例如file_id，nReduce，一个key可能对应多个task_id
	taskId      int           // 任务id，由coordinator分配，全局唯一
	taskType    TaskType      // 任务类型，1 - Map，2 - Reduce
	inputFiles  []*File       // 该任务要处理的文件
	createTime  int64         // 开始时间，用来判断是否超过期限
	outputFiles []*File       // 该任务输出的结果文件
	status      SubTaskStatus // 子任务状态，0 - pending, 1 - doing，2 - success，3 - fail

	nextTask *SubTask // 后指针
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// getTask 获取一个任务
func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	var task *SubTask

	if c.state == MRTaskStateMap {
		// 从待处理队列中拿一个任务出来
		task = c.pendingMapTasks.nextTask
		if task == nil {
			reply = &GetTaskReply{
				Code: ReplyCodeNoMoreTask,
			}
			return nil
		}

		// 从队列中移除
		if err := removeSubTask(c.pendingMapTasks, task); err != nil {
			log.Fatal("map task is not in pending list")
		}

		// 加入到处理中队列
		insertSubTask(c.handlingMapTasks, task)

		task.taskType = TaskTypeMap
		task.createTime = time.Now().Unix()
		task.status = SubTaskStatusDoing

		// 分配一个任务id
		task.taskId = int(c.taskIdGenerator.Add(1))
		c.mapTasks[task.taskId] = task
	} else if c.state == MRTaskStateReduce {
		// 从待处理队列中拿一个任务出来
		task = c.pendingReduceTasks.nextTask
		if task == nil {
			reply = &GetTaskReply{
				Code: ReplyCodeNoMoreTask,
			}
			return nil
		}

		// 从队列中移除
		if err := removeSubTask(c.pendingReduceTasks, task); err != nil {
			log.Fatal("reduce task is not in pending list")
		}

		// 加入到处理中队列
		insertSubTask(c.handlingReduceTasks, task)

		task.taskType = TaskTypeReduce
		task.createTime = time.Now().Unix()
		task.status = SubTaskStatusDoing

		// 分配一个任务id
		task.taskId = int(c.taskIdGenerator.Add(1))
		c.reduceTasks[task.taskId] = task
	} else if c.state == MRTaskStateDone {
		reply = &GetTaskReply{
			Code: ReplyCodeExit,
		}
		return nil
	}

	reply.Code = ReplyCodeSuccess
	reply.TaskId = task.taskId
	reply.TaskType = task.taskType
	reply.Files = task.inputFiles
	reply.NReduce = c.nReduce
	return nil
}

func (c *Coordinator) FinishTask(args *FinishTaskArgs, reply *FinishTaskReply) error {
	c.lock.Lock()
	defer c.lock.Unlock()

	if c.state == MRTaskStateMap {
		task, exist := c.mapTasks[args.TaskId]
		if !exist {
			reply.Code = ReplyCodeInvalidTaskId
			return nil
		}

		// 如果任务不是doing状态，或者过期了，不处理
		if task.status != SubTaskStatusDoing || task.createTime+10 < time.Now().Unix() {
			return nil
		}

		task.status = args.TaskStatus

		// 从处理中队列移除
		if err := removeSubTask(c.handlingMapTasks, task); err != nil {
			log.Fatal("map task is not in handling list")
		}

		if task.status == SubTaskStatusSuccess {
			// 把中间结果保存下来
			task.outputFiles = args.OutputFiles
			// 加入成功队列
			insertSubTask(c.successMapTasks, task)
			c.successMapTaskCnt++
		} else if task.status == SubTaskStatusFail {
			// 加入失败队列
			insertSubTask(c.failMapTasks, task)
			// 重新初始化一个任务
			newTask := initMapTask(task.key, task.inputFiles)
			// 重新返回待处理队列
			insertSubTask(c.pendingMapTasks, newTask)
		}

		return nil
	} else if c.state == MRTaskStateReduce {
		task, exist := c.reduceTasks[args.TaskId]
		if !exist {
			reply.Code = ReplyCodeInvalidTaskId
			return nil
		}

		// 如果任务到终态（success或fail），或者过期了，不处理
		if task.status != SubTaskStatusDoing || task.createTime+10 < time.Now().Unix() {
			return nil
		}

		task.status = args.TaskStatus

		// 从处理中队列移除
		if err := removeSubTask(c.handlingReduceTasks, task); err != nil {
			log.Fatal("reduce task is not in handling list")
		}

		if task.status == SubTaskStatusSuccess {
			task.outputFiles = args.OutputFiles
			// 加入成功队列
			insertSubTask(c.successReduceTasks, task)
			c.successReduceTaskCnt++

			if len(task.outputFiles) != 0 {
				outputFile := task.outputFiles[0]
				_ = os.Rename(outputFile.FilePath, MakeOutputFileName(0, task.key))
			}
		} else if task.status == SubTaskStatusFail {
			// 加入失败队列
			insertSubTask(c.failMapTasks, task)
			// 重新初始化一个任务
			newTask := initReduceTask(task.key, task.inputFiles)
			// 重新返回待处理队列
			insertSubTask(c.pendingReduceTasks, newTask)
		}

		return nil
	} else if c.state == MRTaskStateDone {
		reply = &FinishTaskReply{
			Code: ReplyCodeExit,
		}
		return nil
	} else {
		return ErrInternal
	}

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
	ret := false

	// Your code here.

	select {
	case <-c.doneSignal:
		// 等待所有异步任务退出
		c.wg.Wait()
		ret = true
	default:
	}

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.lock = sync.Mutex{}
	c.taskIdGenerator = atomic.Int64{}
	c.doneSignal = make(chan struct{})
	c.wg = &sync.WaitGroup{}
	c.nReduce = nReduce
	c.state = MRTaskStateMap

	c.inputFiles = make([]*File, len(files))
	for i, file := range files {
		c.inputFiles[i] = &File{
			FileId:   i,
			FilePath: file,
		}
	}

	c.handlingMapTasks = &SubTask{}
	c.successMapTasks = &SubTask{}
	c.failMapTasks = &SubTask{}
	c.successMapTaskCnt = 0
	c.mapTasks = make(map[int]*SubTask)

	// 给每个文件初始化一个任务
	c.pendingMapTasks = &SubTask{} // 链表头
	for _, inputFile := range c.inputFiles {
		task := initMapTask(inputFile.FileId, []*File{inputFile})
		insertSubTask(c.pendingMapTasks, task)
	}

	c.pendingReduceTasks = &SubTask{}
	c.handlingReduceTasks = &SubTask{}
	c.successReduceTasks = &SubTask{}
	c.failMapTasks = &SubTask{}
	c.successReduceTaskCnt = 0
	c.reduceTasks = make(map[int]*SubTask)

	c.wg.Add(2)

	c.doAsyncWork(func() {
		c.expireHandlingTask()
	})

	c.doAsyncWork(func() {
		c.transMRTaskState()
	})

	c.server()
	return &c
}

// initMapTask 初始化一个map task
func initMapTask(fileId int, inputFile []*File) *SubTask {
	return &SubTask{
		key:        fileId,
		taskType:   TaskTypeMap,
		inputFiles: inputFile,
		status:     SubTaskStatusPending,
	}
}

// insertSubTask 把task插入到head后面
func insertSubTask(head *SubTask, task *SubTask) {
	if head == nil || task == nil {
		log.Fatal("insert task error, head or task is nil")
	}

	next := head.nextTask
	head.nextTask = task
	task.nextTask = next
}

// removeSubTask 把task从head指向的队列中移除
func removeSubTask(head *SubTask, task *SubTask) error {
	if head == nil || task == nil {
		fmt.Println("remove task error, head or task is nil")
		return errors.New("remove task error")
	}

	// 头节点，无法移除
	if head == task {
		return nil
	}

	cur := head
	next := cur.nextTask
	for next != nil {
		if next == task {
			cur.nextTask = task.nextTask
			task.nextTask = nil
			break
		}
		cur = next
		next = cur.nextTask
	}

	return nil
}

func (c *Coordinator) doAsyncWork(f func()) {
	go func() {
		defer func() {
			if e := recover(); e != nil {
				log.Println(e)
			}
			c.wg.Done()
		}()

		f()
	}()
}

// expireHandlingTask 定期将超时的任务置为失败状态
func (c *Coordinator) expireHandlingTask() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.doneSignal:
			return
		case <-ticker.C:
			func() {
				c.lock.Lock()
				defer c.lock.Unlock()

				if c.state == MRTaskStateMap {
					task := c.handlingMapTasks.nextTask
					for task != nil {
						if task.createTime+10 < time.Now().Unix() {
							task.status = SubTaskStatusFail

							tmpTask := task.nextTask

							// 从处理中队列移除
							if err := removeSubTask(c.handlingMapTasks, task); err != nil {
								continue
							}
							// 加入失败队列
							insertSubTask(c.failMapTasks, task)
							// 重新初始化一个任务
							newTask := initMapTask(task.key, task.inputFiles)
							// 重新返回待处理队列
							insertSubTask(c.pendingMapTasks, newTask)

							task = tmpTask
						} else {
							task = task.nextTask
						}
					}
				} else if c.state == MRTaskStateReduce {
					task := c.handlingReduceTasks.nextTask
					for task != nil {
						if task.createTime+10 < time.Now().Unix() {
							task.status = SubTaskStatusFail

							tmpTask := task.nextTask

							// 从处理中队列移除
							if err := removeSubTask(c.handlingReduceTasks, task); err != nil {
								continue
							}
							// 加入失败队列
							insertSubTask(c.failMapTasks, task)
							// 重新初始化一个任务
							newTask := initMapTask(task.key, task.inputFiles)
							// 重新返回待处理队列
							insertSubTask(c.pendingReduceTasks, newTask)

							task = tmpTask
						} else {
							task = task.nextTask
						}
					}
				}

			}()

		default:
		}
	}
}

// transMRTaskState 定时检查是不是所有map task都完成了，如果完成了，进入reduce阶段
func (c *Coordinator) transMRTaskState() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.doneSignal:
			return
		case <-ticker.C:
			func() {
				c.lock.Lock()
				defer c.lock.Unlock()

				if c.state == MRTaskStateMap {
					if c.successMapTaskCnt != len(c.inputFiles) {
						return
					}

					nFiles := make(map[int][]*File)

					mapTask := c.successMapTasks.nextTask
					for mapTask != nil {
						intermediateFiles := mapTask.outputFiles
						for _, file := range intermediateFiles {
							// 从文件名中解析出n
							n, err := ExtractNFromIntermediateFilePath(file.FilePath)
							if err != nil {
								fmt.Println("extract n from file path error")
								// 文件名不符合预期，跳过
								continue
							}

							files, exist := nFiles[n]
							if !exist {
								files = make([]*File, 0)
								nFiles[n] = files
							}

							files = append(files, file)
							nFiles[n] = files
						}
						mapTask = mapTask.nextTask
					}

					for i := 1; i <= c.nReduce; i++ {
						// 初始化n个reduce task
						reduceTask := initReduceTask(i, nFiles[i])
						// 加入待处理队列
						insertSubTask(c.pendingReduceTasks, reduceTask)
					}

					c.state = MRTaskStateReduce
				} else if c.state == MRTaskStateReduce {
					if c.successReduceTaskCnt != c.nReduce {
						return
					}

					c.state = MRTaskStateDone

					// 关闭channel，表示整个MR任务结束了
					close(c.doneSignal)
					// fmt.Println("all done")
				}
			}()

		default:
		}
	}
}

// initReduceTask 初始化一个reduce task
func initReduceTask(n int, inputFile []*File) *SubTask {
	return &SubTask{
		key:        n,
		taskType:   TaskTypeReduce,
		inputFiles: inputFile,
		status:     SubTaskStatusPending,
	}
}
