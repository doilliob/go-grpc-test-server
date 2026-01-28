package server

import (
	"context"
	"fmt"
	api "go-grpc/pkg/api/proto"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
)

const (
	port = ":8080"
)

func startServer() *grpc.Server {
	listener, err := net.Listen("tcp", port)
	if err != nil {
		panic(fmt.Errorf("Cannot bind to tcp%s!", port))
	}
	var opts []grpc.ServerOption
	grpcServer := grpc.NewServer(opts...)
	implServer := &TaskServer{}
	implServer.Init()
	api.RegisterTaskManagerServer(grpcServer, implServer)
	// Start server in separate goroutine
	go func() {
		grpcServer.Serve(listener)
	}()
	// Waiting 5 sec for starting server
	time.Sleep(time.Second * 5)

	return grpcServer
}

func stopServer(grpcServer *grpc.Server) {
	grpcServer.Stop()
}

func getClient(t *testing.T) (api.TaskManagerClient, *grpc.ClientConn) {
	conn, err := grpc.Dial(port, grpc.WithInsecure())
	if err != nil {
		t.Errorf("Client: Cannot connect to tcp%s : %s", port, err.Error())
	}
	client := api.NewTaskManagerClient(conn)
	return client, conn
}

func TestSuite(t *testing.T) {
	srv := startServer()
	defer stopServer(srv)
	t.Run("ClientConnection", test_conn)
	t.Run("UnfilledTask", test_unfilled)
	t.Run("NewTask", test_new_task)
	t.Run("ShowTaskInfo", test_show_task_info)
	t.Run("ShowUnknownTaskInfo", test_show_unknown_task)
	t.Run("DeleteTask", test_delete_task)
	t.Run("TestDelay", test_delay)
	t.Run("TestLimit", test_max_limit)
}

func test_conn(t *testing.T) {
	_, conn := getClient(t)
	conn.Close()
}

func test_unfilled(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	// New task
	task := &api.Task{}
	_, err := client.CreateTask(context.Background(), task)
	if err == nil {
		t.Error("Expected unfilled error")
	}
	errorText := err.Error()
	if !strings.Contains(errorText, ERROR_UNFILLED_TASK) {
		t.Errorf("Unexpected error: %s ('%s' expected)", errorText, ERROR_UNFILLED_TASK)
	}
}

func test_new_task(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	// New task
	task := &api.Task{Description: "Test description"}
	tid, err := client.CreateTask(context.Background(), task)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	if tid == nil {
		t.Errorf("Unexpected nil task ID")
	}
	if tid.GetTaskId() < 1 {
		t.Errorf("Unexpected task ID: %d", tid.GetTaskId())
	}
}

func test_show_task_info(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	// New task
	task := &api.Task{Description: "Test description", Delay: 3}
	tid, err := client.CreateTask(context.Background(), task)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	tsk, err := client.ShowTaskInfo(context.Background(), tid)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	if tsk == nil {
		t.Error("Nil Task structure returned!")
	}
	if tsk.TaskId.TaskId != tid.TaskId {
		t.Errorf("Unexpected task ID (got: %d, expected: %d)", tsk.GetTaskId().TaskId, tid.TaskId)
	}
	if tsk.Description != task.Description {
		t.Errorf("Unexpected task description (expected: '%s', got: '%s)", tsk.Description, task.Description)
	}
	if tsk.Delay != task.Delay {
		t.Errorf("Unexpected task delay (got: '%d', expected: '%d')", tsk.Delay, task.Delay)
	}
	if int32(tsk.Status) != int32(api.Task_NEW) {
		t.Errorf("Unexpected task status (got: '%d', expected: '%d')", tsk.Status, api.Task_NEW)
	}
}

func test_show_unknown_task(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	tid := &api.TaskID{TaskId: 10000}
	_, err := client.ShowTaskInfo(context.Background(), tid)
	if err == nil {
		t.Error("Error expected for unknown task!")
	}
	if !strings.Contains(err.Error(), ERROR_TASK_NOT_FOUND) {
		t.Errorf("Unexpected error message for unknown task (expected '%s' in '%s'", ERROR_TASK_NOT_FOUND, err.Error())
	}
}

func test_delete_task(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	// New task
	task := &api.Task{Description: "Test description"}
	tid, err := client.CreateTask(context.Background(), task)
	if err != nil {
		t.Errorf("Unexpected error in creating task: %s", err.Error())
	}
	// Delete it
	_, err = client.DeleteTask(context.Background(), tid)
	if err != nil {
		t.Errorf("Unexpected error in deleting task: %s", err.Error())
	}
	// Show task
	_, err = client.ShowTaskInfo(context.Background(), tid)
	if err == nil {
		t.Errorf("Error expected in showing deleted task")
	}
	if !strings.Contains(err.Error(), ERROR_TASK_NOT_FOUND) {
		t.Errorf("Unexpected error message (expected '%s' in '%s'", ERROR_TASK_NOT_FOUND, err.Error())
	}
}

func test_delay(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	delay := 3
	// New task
	task := &api.Task{Description: "Test description", Delay: int32(delay)}
	tid, err := client.CreateTask(context.Background(), task)
	if err != nil {
		t.Errorf("Unexpected error in creating task: %s", err.Error())
	}
	// Get new task status
	tsk, err := client.ShowTaskInfo(context.Background(), tid)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	if tsk.Status != api.Task_NEW {
		t.Errorf("Unexpected new task status (got: '%d', expected: '%d')", tsk.Status, api.Task_NEW)
	}
	// Get task status after delay
	time.Sleep(time.Duration(delay+1) * time.Second)
	tsk, err = client.ShowTaskInfo(context.Background(), tid)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	if tsk.Status != api.Task_IN_PROGRESS {
		t.Errorf("Unexpected in progress task status (got: '%d', expected: '%d')", tsk.Status, api.Task_IN_PROGRESS)
	}
	// Get task status after 2 * delay (Should be DONE)
	time.Sleep(time.Duration(delay) * time.Second)
	tsk, err = client.ShowTaskInfo(context.Background(), tid)
	if err != nil {
		t.Errorf("Unexpected error: %s", err.Error())
	}
	if tsk.Status != api.Task_DONE {
		t.Errorf("Unexpected done task status (got: '%d', expected: '%d')", tsk.Status, api.Task_DONE)
	}
}

func test_max_limit(t *testing.T) {
	client, conn := getClient(t)
	defer conn.Close()
	for i := 0; i < (MAX_TASKS + 1); i++ {
		// New task
		task := &api.Task{Description: "Test description"}
		_, err := client.CreateTask(context.Background(), task)
		if err != nil {
			if strings.Contains(err.Error(), ERROR_MAX_TASKS_LIMIT) {
				return
			}
			t.Errorf("Unexpected limit error message: %s", err.Error())
		}
	}
	t.Errorf("Limit was not reached!")
}
