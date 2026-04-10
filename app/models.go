package main

import (
    "sync"
    "time"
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

type BlockingManager struct {
    Mu      sync.Mutex
    Waiting map[string][]chan string
}

var BlManager = &BlockingManager{
    Waiting: make(map[string][]chan string),
}

type Stream struct {
    ID      string
    Field   map[string]string
}