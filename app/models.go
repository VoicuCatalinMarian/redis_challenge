package main

import (
    "sync"
    "time"
    "net"
)

type ValueWithExpiry struct {
    Value     any
    Type      string
    ExpiresAt time.Time
}

type User struct {
    Name      string
    NoPass    bool
    Passwords []string
}

type ListBlockingManager struct {
    Mu      sync.Mutex
    Waiting map[string][]chan string
}

var ListBlManager = &ListBlockingManager{
    Waiting: make(map[string][]chan string),
}

type StreamBlockingManager struct {
    Mu      sync.Mutex
    Waiting map[string][]chan struct{}
}

var StreamBlManager = &StreamBlockingManager{
    Waiting: make(map[string][]chan struct{}),
}

type Stream struct {
    ID      string
    Field   map[string]string
}

type TransactionState struct {
    inTransaction   bool
    queue           [][]string
}

type MockConn struct {
    net.Conn
    Buffer      []byte
}