package server

import (
	"context"
	"errors"
	api "go-grpc/pkg/api/proto"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	MAX_TASKS                   = 10
	ERROR_MAX_TASKS_LIMIT       = "Maximum tasks count is exceeded!"
	ERROR_UNFILLED_TASK         = "Unfilled task"
	ERROR_INTERNAL_SERVER_ERROR = "Internal server error"
	ERROR_TASK_NOT_FOUND        = "Task is not exists"
)

type Task struct {
	id     uint32
	descr  string
	status uint32
	delay  uint32
}

func (t *Task) Validate() error {
	if t.descr == "" {
		return errors.New(ERROR_UNFILLED_TASK)
	}
	return nil
}

// GRPC

type TaskServer struct {
	api.UnimplementedTaskManagerServer
	lock    sync.Mutex
	last_id uint32
	tasks   map[uint32]*Task
}

func (ts *TaskServer) Init() {
	ts.tasks = make(map[uint32]*Task, 0)
	ts.last_id = 0
}

func (ts *TaskServer) getNewId() uint32 {
	ts.last_id += 1
	return ts.last_id
}
func (ts *TaskServer) CreateTask(ctx context.Context, tsk *api.Task) (*api.TaskID, error) {
	ts.lock.Lock()
	defer ts.lock.Unlock()

	if len(ts.tasks) == MAX_TASKS {
		return nil, errors.New(ERROR_MAX_TASKS_LIMIT)
	}

	// Create new
	var task Task
	task.id = ts.getNewId()
	if _, ok := ts.tasks[task.id]; ok {
		return &api.TaskID{TaskId: int32(task.id)}, errors.New(ERROR_INTERNAL_SERVER_ERROR)
	}
	task.status = uint32(api.Task_NEW)
	task.delay = uint32(tsk.Delay)
	task.descr = tsk.Description
	if err := task.Validate(); err != nil {
		return nil, err
	}
	// Add
	ts.tasks[task.id] = &task

	// Schedule task execution (do work)
	go func() {
		time.Sleep(time.Duration(task.delay) * time.Second)
		task.status = uint32(api.Task_IN_PROGRESS)
		time.Sleep(time.Duration(task.delay) * time.Second)
		task.status = uint32(api.Task_DONE)
	}()

	return &api.TaskID{TaskId: int32(task.id)}, nil
}

func (ts *TaskServer) DeleteTask(ctx context.Context, tsk *api.TaskID) (*emptypb.Empty, error) {
	ts.lock.Lock()
	defer ts.lock.Unlock()
	if _, ok := ts.tasks[uint32(tsk.GetTaskId())]; !ok {
		return &emptypb.Empty{}, errors.New(ERROR_TASK_NOT_FOUND)
	}
	delete(ts.tasks, uint32(tsk.GetTaskId()))
	return &emptypb.Empty{}, nil
}

func (ts *TaskServer) ShowTaskInfo(ctx context.Context, tsk *api.TaskID) (*api.Task, error) {
	ts.lock.Lock()
	defer ts.lock.Unlock()
	if _, ok := ts.tasks[uint32(tsk.GetTaskId())]; !ok {
		return nil, errors.New(ERROR_TASK_NOT_FOUND)
	}
	curr := ts.tasks[uint32(tsk.GetTaskId())]
	task := &api.Task{
		TaskId:      &api.TaskID{TaskId: int32(curr.id)},
		Description: curr.descr,
		Delay:       int32(curr.delay),
		Status:      api.Task_TaskStatus(curr.status),
	}
	return task, nil
}
